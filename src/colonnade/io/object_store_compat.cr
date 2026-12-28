require "object-store"

module Colonnade
  # Compatibility bridge exposing standalone `object-store` types under
  # `Colonnade::IOStore` for seamless integration across Colonnade shards.
  #
  # ```
  # store = Colonnade::IOStore::MemoryObjectStore.new
  # store.put("hello.txt", "world".to_slice)
  # String.new(store.get("hello.txt")) # => "world"
  # ```
  module IOStore
    # Alias for `::ObjectStore`, the abstract object storage interface.
    alias ObjectStore = ::ObjectStore

    # Alias for `::ObjectStore::Error`, the base exception for object store operations.
    alias Error = ::ObjectStore::Error

    # Alias for `::ObjectStore::PreconditionFailedError`, raised when a conditional put or get fails.
    alias PreconditionFailedError = ::ObjectStore::PreconditionFailedError

    # Alias for `::ObjectStore::NotFoundError`, raised when a requested object key does not exist.
    alias NotFoundError = ::ObjectStore::NotFoundError

    # Alias for `::ObjectStore::NotModifiedError`, raised when a conditional GET matches an ETag or timestamp.
    alias NotModifiedError = ::ObjectStore::NotModifiedError

    # Alias for `::ObjectStore::ObjectMeta`, holding size, ETag, and modification metadata for an object.
    alias ObjectMeta = ::ObjectStore::ObjectMeta

    # Alias for `::ObjectStore::PutMode`, configuring unconditional or conditional object writes.
    alias PutMode = ::ObjectStore::PutMode

    # Alias for `::ObjectStore::GetOptions`, specifying byte ranges and conditional headers for reads.
    alias GetOptions = ::ObjectStore::GetOptions

    # Alias for `::ObjectStore::ListResult`, returning paginated object keys and common prefixes.
    alias ListResult = ::ObjectStore::ListResult

    # Alias for `::ObjectStore::MultipartUpload`, representing an in-progress multipart upload session.
    alias MultipartUpload = ::ObjectStore::MultipartUpload

    # Alias for `::ObjectStore::BufferedMultipartUpload`, buffering multipart upload chunks in memory.
    alias BufferedMultipartUpload = ::ObjectStore::BufferedMultipartUpload

    # Alias for `::ObjectStore::MultipartWriteIO`, providing a streaming `IO` backed by multipart uploads.
    alias MultipartWriteIO = ::ObjectStore::MultipartWriteIO

    # Alias for `::ObjectStore::MemoryObjectStore`, an in-memory object store implementation.
    alias MemoryObjectStore = ::ObjectStore::MemoryObjectStore

    # Alias for `::ObjectStore::InMemoryObjectStore`, an in-memory object store implementation.
    alias InMemoryObjectStore = ::ObjectStore::InMemoryObjectStore

    # Alias for `::ObjectStore::LocalObjectStore`, a local filesystem-backed object store.
    alias LocalObjectStore = ::ObjectStore::LocalObjectStore

    # Alias for `::ObjectStore::HttpObjectStore`, a read-only HTTP/HTTPS object store client.
    alias HttpObjectStore = ::ObjectStore::HttpObjectStore

    # Alias for `::ObjectStore::CachingObjectStore`, an object store wrapper adding local caching.
    alias CachingObjectStore = ::ObjectStore::CachingObjectStore

    # Alias for `::ObjectStore::ObjectStoreRegistry`, resolving URI schemes to registered object stores.
    alias ObjectStoreRegistry = ::ObjectStore::ObjectStoreRegistry

    # Alias for `::ObjectStore::RangeReadIO`, a seekable read-only `IO` issuing byte-range reads.
    alias RangeReadIO = ::ObjectStore::RangeReadIO
  end
end
