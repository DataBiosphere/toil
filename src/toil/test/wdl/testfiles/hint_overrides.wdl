version 1.2

task with_hints {
  input {
    String x = "hi"
  }
  command <<<
    echo ~{x} $RANDOM
  >>>
  output {
    String out = read_string(stdout())
  }
  hints {
    max_cpu: 1
    max_memory: "1 GiB"
    inputs: input {
      x: hints { localization_optional: true }
    }
  }
}

workflow hint_overrides {
  call with_hints
  output {
    String out = with_hints.out
  }
}
