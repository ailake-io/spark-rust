# `array_repeat` native SQL implementation

The local SQL engine and Spark Connect use the native Rust `array_repeat`
implementation. It follows Catalyst's result shape: the count input is coerced
to `INT`; a null count returns a null array; zero or negative counts return an
empty array; and a null element is repeated as a null item. The output item's
nullability follows the element expression, while output-array nullability
follows the count expression.

For notebook safety, one evaluation is capped at 8,000,000 output elements.
