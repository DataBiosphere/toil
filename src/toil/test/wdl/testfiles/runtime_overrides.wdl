version 1.2

task with_requirements {
  command <<<
    echo requirements
  >>>
  output {
    String out = read_string(stdout())
  }
  requirements {
    cpu: 1
    memory: "1 GiB"
  }
}

task with_runtime {
  command <<<
    echo runtime
  >>>
  output {
    String out = read_string(stdout())
  }
  runtime {
    cpu: 1
    memory: "1 GiB"
  }
}

workflow runtime_overrides {
  call with_requirements
  call with_runtime
  output {
    String requirements_out = with_requirements.out
    String runtime_out = with_runtime.out
  }
}
