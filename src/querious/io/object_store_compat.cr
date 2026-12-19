require "object-store"

module Querious
  # Compatibility bridge exposing standalone `object-store` types under
  # `Querious::IOStore` for seamless integration across Querious shards.
  module IOStore
    alias ObjectStore = ::ObjectStore
    alias Error = ::ObjectStore::Error
    alias PreconditionFailedError = ::ObjectStore::PreconditionFailedError
    alias NotFoundError = ::ObjectStore::NotFoundError
    alias NotModifiedError = ::ObjectStore::NotModifiedError
    alias ObjectMeta = ::ObjectStore::ObjectMeta
    alias PutMode = ::ObjectStore::PutMode
    alias GetOptions = ::ObjectStore::GetOptions
    alias ListResult = ::ObjectStore::ListResult
    alias MultipartUpload = ::ObjectStore::MultipartUpload
    alias BufferedMultipartUpload = ::ObjectStore::BufferedMultipartUpload
    alias MultipartWriteIO = ::ObjectStore::MultipartWriteIO
    alias MemoryObjectStore = ::ObjectStore::MemoryObjectStore
    alias InMemoryObjectStore = ::ObjectStore::InMemoryObjectStore
    alias LocalObjectStore = ::ObjectStore::LocalObjectStore
    alias HttpObjectStore = ::ObjectStore::HttpObjectStore
    alias CachingObjectStore = ::ObjectStore::CachingObjectStore
    alias ObjectStoreRegistry = ::ObjectStore::ObjectStoreRegistry
    alias RangeReadIO = ::ObjectStore::RangeReadIO
  end
end
