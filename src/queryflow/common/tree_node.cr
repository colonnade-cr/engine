module QueryFlow
  # Mixin for immutable expression and plan trees supporting clean block-based
  # top-down and bottom-up rewrites (idiomatic Crystal equivalent of DataFusion's
  # `TreeNode` trait).
  #
  # ```
  # rewritten = expr.transform_up do |node|
  #   node.is_a?(QueryFlow::ColumnExpr) ? QueryFlow.col("new_#{node.name}") : node
  # end
  # ```
  module TreeNode(T)
    # Returns the immediate child nodes of this tree node.
    abstract def children : Array(T)

    # Returns a copy of this node with its children replaced by `children`.
    abstract def with_new_children(children : Array(T)) : T

    # Top-down rewrite: transforms `self` first, then recursively transforms its children.
    def transform_down(&block : T -> T) : T
      current = yield self.as(T)
      kids = current.children
      return current if kids.empty?

      changed = false
      new_kids = kids.map do |child|
        rewritten = child.transform_down(&block)
        changed = true unless rewritten.same?(child)
        rewritten
      end

      changed ? current.with_new_children(new_kids) : current
    end

    # Bottom-up rewrite: recursively transforms children first, then transforms `self`.
    def transform_up(&block : T -> T) : T
      kids = children
      current = if kids.empty?
                  self.as(T)
                else
                  changed = false
                  new_kids = kids.map do |child|
                    rewritten = child.transform_up(&block)
                    changed = true unless rewritten.same?(child)
                    rewritten
                  end
                  changed ? with_new_children(new_kids) : self.as(T)
                end

      yield current
    end

    # Pre-order read-only traversal over every node in the tree.
    def visit(&block : T ->) : Nil
      yield self.as(T)
      children.each(&.visit(&block))
    end
  end
end
