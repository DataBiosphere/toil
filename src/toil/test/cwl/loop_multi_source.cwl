cwlVersion: v1.3.0-dev1
class: Workflow
requirements:
  InlineJavascriptRequirement: {}
  MultipleInputFeatureRequirement: {}
inputs:
  i: int
outputs:
  answer:
    type: int?
    outputSource: loop/first
steps:
  loop:
    in: {i: i}
    out: [first, second]
    when: $(inputs.i < 20)
    loop:
      i:
        outputSource: [first, second]
        pickValue: the_only_non_null
    outputMethod: last_iteration
    run:
      class: ExpressionTool
      inputs:
        i: int
      outputs:
        first: int
        second: int?
      expression: '${return {first: inputs.i + 1, second: null};}'
