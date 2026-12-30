require 'digest'
require 'json'
require_relative 'session_file'

module Citri
  # The files of PromptCache#open_disk: one per conversation, which stay when
  # the server exits. A file has the K/V in pieces, as the cache cuts it, so
  # that a conversation can be read up to any of its checkpoints; then the
  # state at each checkpoint, the tokens, a JSON manifest, and FOOTER bytes
  # (MAGIC, the version, and the manifest's offset and length).
  #
  # Names follow llama-server's *.pcache-* pattern, and a file's modification
  # time is when its conversation was last used, so that with shared: one limit
  # can cover the files of several servers in a directory, llama-server's too.
  class DiskCache
    MAGIC = 'CITRIPCD'.b
    VERSION = 1
    FOOTER = 28
    # pieces: [from, to, offset, sizes] in order. states: [offset, snapshots]
    # by position, snapshots being [sizes, meta] with the metadata encoded.
    Entry = Struct.new(:path, :tokens, :pieces, :states, :size, :mtime)

    # The conversations in the files, the one used least recently first.
    attr_reader :entries

    # key: what the files depend on. Files of the same stem with another key
    # are deleted, unless shared. limit_mib: negative for no limit.
    def initialize(dir, stem:, key:, limit_mib:, shared: false)
      raise ArgumentError, "cache-dir #{dir} is not a writable directory" unless File.directory?(dir) && File.writable?(dir)
      @dir, @shared = dir, shared
      @limit = limit_mib*1024**2 unless limit_mib.negative?
      @key = Digest::SHA256.hexdigest(key)
      @stem = "#{stem}.citri.pcache-"
      @prefix = "#{@stem}#{@key[0,16]}-"
      @entries, @seq = [], 0
      index
      make_room(0)
      warn format('citri: prompt cache: disk tier at %s*, %d prompts, %.1f MiB (limit %s%s)', File.join(@dir,@prefix),
                  @entries.size, mib(bytes), @limit ? format('%.1f MiB', mib(@limit)) : 'none', @shared ? ', shared' : '')
    end

    def bytes = @entries.sum(&:size)

    # Writes a conversation, for which the block gets a proc to call with each
    # piece (from, to, strings). states: procs that return the snapshots, by
    # position, the last one at the end of tokens. bytes: about what it takes.
    # Returns whether the conversation is on disk.
    def write(tokens, states:, bytes:, used_at: Time.now)
      return true if @entries.any? { |e| e.states.key?(tokens.size) && e.tokens.first(tokens.size) == tokens }
      return false if @limit && bytes > @limit
      # Those that this one continues have nothing more to offer.
      @entries.select { |e| e.tokens == tokens.first(e.tokens.size) }.each { |e| remove(e) }
      make_room(bytes)
      started = clock
      path = next_path
      temporary = "#{path}.tmp"
      File.open(temporary, File::WRONLY | File::CREAT | File::EXCL, 0o600) do |io|
        at = 0
        put = lambda do |data|
          raise IOError, 'short cache write' unless io.pwrite(data, at) == data.bytesize
          at += data.bytesize
        end
        pieces = []
        yield(lambda do |from, to, strings|
          pieces << [from, to, at, strings.map(&:bytesize)]
          strings.each(&put)
        end)
        table = states.sort_by(&:first).map do |position, load|
          start = at
          [position, start, load.call.map { |parts, meta| [parts.each(&put).map(&:bytesize), SessionFile.encode(meta)] }]
        end
        start = at
        put.(tokens.pack('q<*'))
        json = JSON.generate('key' => @key, 'tokens' => [start, tokens.size], 'pieces' => pieces, 'states' => table)
        start = at
        put.(json)
        put.(MAGIC + [VERSION, start, json.bytesize].pack('L<Q<Q<'))
        io.fdatasync
      end
      File.utime(used_at, used_at, temporary)
      File.rename(temporary, path)
      entry = File.open(path, 'rb') { |io| read_entry(io, path) } or raise IOError, 'the file cannot be read back'
      @entries << entry
      @entries.sort_by!(&:mtime)
      warn format('citri: prompt cache: moved %d tokens (%.1f MiB) to disk in %.2f s: %s', tokens.size, mib(entry.size), clock-started, path)
      true
    ensure
      File.unlink(temporary) if temporary && File.exist?(temporary)
    end

    # The entry's file, or nil, without the entry, if it is gone or another one.
    def open(entry)
      io = File.open(entry.path, 'rb')
      raise IOError, 'changed on disk' unless read_entry(io, entry.path)&.tokens == entry.tokens
      io
    rescue SystemCallError, IOError => e
      io&.close
      remove(entry, e.message)
      nil
    end

    # The strings of one of the entry's pieces.
    def read_piece(io, piece) = read(io, piece[2], piece[3])

    # The snapshots at a position: [[parts, meta], ...].
    def read_state(io, entry, position)
      at, snapshots = entry.states.fetch(position)
      snapshots.map do |sizes, meta|
        parts = read(io, at, sizes)
        at += sizes.sum
        [parts, SessionFile.decode(meta)]
      end
    end

    # The conversation was used, and its file stays.
    def touch(entry)
      entry.mtime = Time.now
      @entries.sort_by!(&:mtime)
      File.utime(entry.mtime, entry.mtime, entry.path)
    rescue Errno::ENOENT
      @entries.delete(entry)
    end

    # why: for the log.
    def remove(entry, why = nil)
      @entries.delete(entry)
      unlink(entry.path, why)
    end

    private

    def clock = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    def mib(bytes) = bytes/1048576.0

    # Another server with the same settings may use the directory too.
    def next_path
      loop do
        path = File.join(@dir, "#{@prefix}#{@seq}")
        @seq += 1
        return path unless File.exist?(path) || File.exist?("#{path}.tmp")
      end
    end

    def read(io, at, sizes)
      sizes.map do |bytes|
        next ''.b if bytes.zero?
        data = io.pread(bytes, at)
        raise IOError, 'short cache read' unless data.bytesize == bytes
        at += bytes
        data
      end
    end

    # The entry of an open file, without its K/V and states; nil if the file is
    # incomplete or has another key.
    def read_entry(io, path)
      size = io.size
      return if size < FOOTER
      footer = io.pread(FOOTER, size-FOOTER)
      version, start, length = footer.byteslice(MAGIC.bytesize..).unpack('L<Q<Q<')
      return unless footer.start_with?(MAGIC) && version == VERSION && start+length+FOOTER == size
      manifest = JSON.parse(io.pread(length, start))
      return unless manifest['key'] == @key
      at, count = manifest.fetch('tokens')
      tokens = io.pread(count*8, at).unpack('q<*')
      states = manifest.fetch('states').to_h { |position, offset, snapshots| [position, [offset, snapshots]] }
      return unless count.positive? && tokens.size == count && states.key?(count) && manifest.fetch('pieces').last&.at(1) == count
      Entry.new(path, tokens, manifest['pieces'], states, size, io.mtime)
    rescue JSON::ParserError, KeyError, EOFError
      nil
    end

    def index
      Dir.children(@dir).sort.each do |name|
        next unless name.start_with?(@stem)
        path = File.join(@dir, name)
        next unless File.file?(path)
        if !name.start_with?(@prefix)
          unlink(path, 'other settings') unless @shared
        elsif name.end_with?('.tmp')
          unlink(path, 'interrupted write')
        elsif (entry = File.open(path, 'rb') { |io| read_entry(io, path) })
          @entries << entry
        else
          unlink(path, 'unreadable')
        end
      rescue Errno::ENOENT # removed by another server meanwhile
        next
      end
      @entries.sort_by!(&:mtime)
    end

    def unlink(path, why = nil)
      warn "citri: prompt cache: removing disk entry #{path} (#{why})" if why
      File.unlink(path)
    rescue Errno::ENOENT
      nil
    end

    def make_room(more)
      return unless @limit
      unless @shared
        remove(@entries.first, 'making room') while !@entries.empty? && bytes+more > @limit
        return
      end
      files = Dir.children(@dir).filter_map do |name|
        next unless name.include?('.pcache-') && !name.end_with?('.tmp')
        path = File.join(@dir, name)
        stat = File.stat(path)
        [stat.mtime, path, stat.size] if stat.file?
      rescue Errno::ENOENT
        nil
      end.sort
      total = files.sum(&:last)
      files.each do |_, path, size|
        break if total+more <= @limit
        unlink(path, 'making room on shared disk')
        @entries.reject! { |entry| entry.path == path }
        total -= size
      end
    end
  end
end
