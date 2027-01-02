{% if flag?(:linux) %}
  # Crystal exports every method of a program, which only matters to libraries
  # that it loads by itself. GNU's linker reads names with an `@`, as those of
  # inherited methods have, as versions of symbols. There can't be more than
  # 32,767 of those. Programs with more get built, but don't start: "undefined
  # symbol: __libc_start_main, version …".
  #
  # QueryFlow is large enough for that, so this turns the exports off. Backtraces
  # come from debug information instead, and have no names with `--no-debug`.
  @[Link(ldflags: "-Wl,--no-export-dynamic")]
  lib LibC
  end
{% end %}
