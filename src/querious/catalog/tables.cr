require "./table_provider"
require "../physical_plan/sources"

module Querious
  # Bounded in-memory `TableProvider` backed by a list of `RecordBatch`es.
  class MemoryTable
    include TableProvider

    getter schema : Columnar::Schema
    getter batches : Array(Columnar::RecordBatch)

    def initialize(@schema : Columnar::Schema, @batches : Array(Columnar::RecordBatch))
    end

    def boundedness : Boundedness
      Boundedness::Bounded
    end

    def scan(
      projection : Array(Int32)?,
      filters : Array(LogicalExpr),
      fetch : Int64?,
    ) : ExecutionPlan
      Physical::MemorySourceExec.new(@schema, @batches, projection, fetch)
    end

    def release : Nil
      @batches.each(&.release)
    end
  end

  # Unbounded streaming `TableProvider` backed by a live `Channel(StreamMessage)`.
  class ChannelTable
    include TableProvider

    getter schema : Columnar::Schema
    getter channel : Channel(StreamMessage)

    def initialize(@schema : Columnar::Schema, @channel : Channel(StreamMessage))
    end

    def boundedness : Boundedness
      Boundedness::Unbounded
    end

    def scan(
      projection : Array(Int32)?,
      filters : Array(LogicalExpr),
      fetch : Int64?,
    ) : ExecutionPlan
      Physical::ChannelSourceExec.new(@schema, @channel, projection, fetch)
    end
  end
end
