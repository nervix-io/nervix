#!/usr/bin/env python3
"""Train and write a tiny ONNX model for Nervix inferencer tests.

The model is intentionally dependency-free: it trains a two-feature linear
regressor with plain Python and writes the ONNX protobuf wire format directly.
The per-message model has `features: FLOAT[2] -> score: FLOAT[1]`.
The alternate per-message model has the same signature and different parameters, so tests can
tell which of two resource versions produced a score.
The batch model has `features, mask: FLOAT[batch, 2] -> scores: FLOAT[batch, 2]`.
Its outputs include a batch-wide feature mean so tests can distinguish one
collected-batch invocation from repeated single-message invocations.
The slow model has the per-message signature and keeps one CPU busy for about two seconds a run.
The table model has the per-message signature, 4 MiB of weights and 4 MiB of working memory.
"""

from __future__ import annotations

import argparse
import math
import struct
from pathlib import Path


TENSOR_FLOAT = 1
TENSOR_INT64 = 7
TENSOR_DOUBLE = 11


def key(field_number: int, wire_type: int) -> bytes:
    return varint((field_number << 3) | wire_type)


def varint(value: int) -> bytes:
    out = bytearray()
    while value >= 0x80:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def fixed32(value: float) -> bytes:
    return struct.pack("<f", value)


def field_varint(field_number: int, value: int) -> bytes:
    return key(field_number, 0) + varint(value)


def field_fixed32(field_number: int, value: float) -> bytes:
    return key(field_number, 5) + fixed32(value)


def field_string(field_number: int, value: str) -> bytes:
    data = value.encode("utf-8")
    return key(field_number, 2) + varint(len(data)) + data


def field_bytes(field_number: int, value: bytes) -> bytes:
    return key(field_number, 2) + varint(len(value)) + value


def message_field(field_number: int, value: bytes) -> bytes:
    return field_bytes(field_number, value)


def train_linear_regressor() -> tuple[list[float], float]:
    weights = [0.75, -0.5]
    bias = 0.125

    for value in [*weights, bias]:
        if not math.isfinite(value):
            raise RuntimeError("training produced a non-finite parameter")
    return weights, bias


def tensor_shape(dims: list[int | str]) -> bytes:
    out = bytearray()
    for dim in dims:
        if isinstance(dim, str):
            out += message_field(1, field_string(2, dim))
        else:
            out += message_field(1, field_varint(1, dim))
    return bytes(out)


def tensor_type(dims: list[int | str], element_type: int = TENSOR_FLOAT) -> bytes:
    tensor = field_varint(1, element_type) + message_field(2, tensor_shape(dims))
    return message_field(1, tensor)


def value_info(
    name: str, dims: list[int | str], element_type: int = TENSOR_FLOAT
) -> bytes:
    return field_string(1, name) + message_field(2, tensor_type(dims, element_type))


def tensor_initializer(name: str, dims: list[int], values: list[float]) -> bytes:
    out = bytearray()
    for dim in dims:
        out += field_varint(1, dim)
    out += field_varint(2, TENSOR_FLOAT)
    for value in values:
        out += field_fixed32(4, value)
    out += field_string(8, name)
    return bytes(out)


def constant_initializer(name: str, dims: list[int], value: float) -> bytes:
    """One F32 tensor whose every entry is `value`, stored as raw little-endian bytes."""
    out = bytearray()
    for dim in dims:
        out += field_varint(1, dim)
    out += field_varint(2, TENSOR_FLOAT)
    out += field_string(8, name)
    out += field_bytes(9, struct.pack("<f", value) * math.prod(dims))
    return bytes(out)


def int64_initializer(name: str, dims: list[int], values: list[int]) -> bytes:
    out = bytearray()
    for dim in dims:
        out += field_varint(1, dim)
    out += field_varint(2, TENSOR_INT64)
    for value in values:
        if value < 0:
            raise ValueError("the generator writes only non-negative INT64 values")
        out += field_varint(7, value)
    out += field_string(8, name)
    return bytes(out)


def attribute_int(name: str, value: int) -> bytes:
    return field_string(1, name) + field_varint(3, value) + field_varint(20, 2)


def attribute_ints(name: str, values: list[int]) -> bytes:
    out = bytearray(field_string(1, name))
    for value in values:
        out += field_varint(8, value)
    out += field_varint(20, 7)
    return bytes(out)


def node(
    op_type: str,
    inputs: list[str],
    outputs: list[str],
    name: str,
    attributes: list[bytes] | None = None,
) -> bytes:
    out = bytearray()
    for input_name in inputs:
        out += field_string(1, input_name)
    for output_name in outputs:
        out += field_string(2, output_name)
    out += field_string(3, name)
    out += field_string(4, op_type)
    for attribute in attributes or []:
        out += message_field(5, attribute)
    return bytes(out)


ALTERNATE_WEIGHTS = [-0.25, 0.5]
ALTERNATE_BIAS = 0.5


def per_message_graph(name: str, weights: list[float], bias: float) -> bytes:
    out = bytearray()
    out += message_field(1, node("MatMul", ["features", "weights"], ["linear"], "linear"))
    out += message_field(1, node("Add", ["linear", "bias"], ["score"], "score"))
    out += field_string(2, name)
    out += message_field(5, tensor_initializer("weights", [2, 1], weights))
    out += message_field(5, tensor_initializer("bias", [1], [bias]))
    out += message_field(11, value_info("features", [2]))
    out += message_field(12, value_info("score", [1]))
    return bytes(out)


def batch_graph() -> bytes:
    out = bytearray()
    out += message_field(
        1,
        node(
            "ReduceMean",
            ["features"],
            ["feature_mean"],
            "feature_mean",
            [attribute_ints("axes", [0]), attribute_int("keepdims", 1)],
        ),
    )
    out += message_field(1, node("Add", ["features", "mask"], ["combined"], "combine"))
    out += message_field(1, node("Add", ["combined", "feature_mean"], ["scores"], "scores"))
    out += field_string(2, "nervix_batch_score")
    out += message_field(11, value_info("features", ["batch", 2]))
    out += message_field(11, value_info("mask", ["batch", 2]))
    out += message_field(12, value_info("scores", ["batch", 2]))
    return bytes(out)


def dynamic_batch_graph() -> bytes:
    out = bytearray()
    out += message_field(
        1,
        node(
            "ReduceMean",
            ["features"],
            ["feature_mean"],
            "feature_mean",
            [attribute_ints("axes", [0]), attribute_int("keepdims", 1)],
        ),
    )
    out += message_field(1, node("Add", ["features", "mask"], ["combined"], "combine"))
    out += message_field(1, node("Add", ["combined", "feature_mean"], ["scores"], "scores"))
    out += field_string(2, "nervix_dynamic_batch_score")
    shape: list[int | str] = ["batch", "sequence", 2]
    out += message_field(11, value_info("features", shape))
    out += message_field(11, value_info("mask", shape))
    out += message_field(12, value_info("scores", shape))
    return bytes(out)


def f64_graph() -> bytes:
    out = bytearray()
    out += message_field(1, node("Identity", ["features"], ["score"], "score"))
    out += field_string(2, "nervix_f64_score")
    out += message_field(11, value_info("features", [2], TENSOR_DOUBLE))
    out += message_field(12, value_info("score", [2], TENSOR_DOUBLE))
    return bytes(out)


def matrix_graph() -> bytes:
    out = bytearray()
    out += message_field(1, node("Identity", ["matrix"], ["transformed"], "transformed"))
    out += field_string(2, "nervix_matrix_identity")
    out += message_field(11, value_info("matrix", [2, 3]))
    out += message_field(12, value_info("transformed", [2, 3]))
    return bytes(out)


def scalar_graph() -> bytes:
    out = bytearray()
    out += message_field(1, node("Identity", ["value"], ["result"], "result"))
    out += field_string(2, "nervix_scalar_identity")
    out += message_field(11, value_info("value", []))
    out += message_field(12, value_info("result", []))
    return bytes(out)


def running_sum_graph(*, score_shape_from_features: bool = False) -> bytes:
    """Expose the previous sum and its successor as explicit model ports."""
    out = bytearray()
    out += message_field(
        1, node("Add", ["state_in", "features"], ["state_out"], "advance_state")
    )
    out += message_field(
        1,
        node(
            "ReduceSum",
            ["state_out"],
            ["sum" if score_shape_from_features else "score"],
            "score",
            [attribute_int("keepdims", 1)],
        ),
    )
    if score_shape_from_features:
        # A first feature of 1 keeps the one-element score; 2 makes Reshape refuse the run.
        # The state successor has already been computed, so refusal tests atomic state advance.
        out += message_field(
            1, node("Split", ["features"], ["requested_size", "unused"], "read_size")
        )
        out += message_field(
            1, node("Cast", ["requested_size"], ["score_shape"], "score_shape", [attribute_int("to", 7)])
        )
        out += message_field(1, node("Reshape", ["sum", "score_shape"], ["score"], "check_size"))
    out += field_string(2, "nervix_checked_running_sum" if score_shape_from_features else "nervix_running_sum")
    out += message_field(11, value_info("features", [2]))
    out += message_field(11, value_info("state_in", [2]))
    out += message_field(12, value_info("score", [1]))
    out += message_field(12, value_info("state_out", [2]))
    return bytes(out)


def paired_running_sum_graph() -> bytes:
    """Carry two named state values under port names unlike the fields they hold.

    `next_total` adds the features to `carry_total`, and `next-count` adds one to the scalar
    `carry-count`. `score` sums `next_total` and `seen` repeats the new count, so routes observe
    both values advance. A first feature of 2 makes Reshape refuse the run after both successors
    have been computed, so a refused run tests that both values keep their preceding generation.
    """
    out = bytearray()
    out += message_field(
        1, node("Add", ["carry_total", "features"], ["next_total"], "advance_total")
    )
    out += message_field(1, node("Add", ["carry-count", "one"], ["next-count"], "advance_count"))
    out += message_field(1, node("Identity", ["next-count"], ["seen"], "seen"))
    out += message_field(
        1,
        node("ReduceSum", ["next_total"], ["sum"], "sum", [attribute_int("keepdims", 1)]),
    )
    out += message_field(
        1, node("Split", ["features"], ["requested_size", "unused"], "read_size")
    )
    out += message_field(
        1, node("Cast", ["requested_size"], ["score_shape"], "score_shape", [attribute_int("to", 7)])
    )
    out += message_field(1, node("Reshape", ["sum", "score_shape"], ["score"], "check_size"))
    out += field_string(2, "nervix_paired_running_sum")
    out += message_field(5, tensor_initializer("one", [], [1.0]))
    out += message_field(11, value_info("features", [2]))
    out += message_field(11, value_info("carry_total", [2]))
    out += message_field(11, value_info("carry-count", []))
    out += message_field(12, value_info("score", [1]))
    out += message_field(12, value_info("seen", []))
    out += message_field(12, value_info("next_total", [2]))
    out += message_field(12, value_info("next-count", []))
    return bytes(out)


# 256 KiB of F32 state per branch: wide enough that a few branches outgrow a few MiB of memory,
# well within the one 8 MiB snapshot section a declaration must fit.
WIDE_STATE_ELEMENTS = 64 * 1024


def wide_running_sum_graph() -> bytes:
    """Carry a wide state, adding one feature to every value by broadcasting it."""
    out = bytearray()
    out += message_field(
        1, node("Add", ["state_in", "features"], ["state_out"], "advance_state")
    )
    out += message_field(
        1,
        node(
            "ReduceSum",
            ["state_out"],
            ["score"],
            "score",
            [attribute_int("keepdims", 1)],
        ),
    )
    out += field_string(2, "nervix_wide_running_sum")
    out += message_field(11, value_info("features", [1]))
    out += message_field(11, value_info("state_in", [WIDE_STATE_ELEMENTS]))
    out += message_field(12, value_info("score", [1]))
    out += message_field(12, value_info("state_out", [WIDE_STATE_ELEMENTS]))
    return bytes(out)


# The side of the square matrix a slow run multiplies, and how many products it computes. One run
# keeps one CPU busy for about two seconds, so the runs of several branches overlap long enough to
# be observed while they run.
SLOW_MATRIX_SIDE = 1024
SLOW_PRODUCTS = 128


def slow_score_graph() -> bytes:
    """Spend a fixed amount of CPU on every run, with no weights to store.

    The run spreads the sum of its two features over a square matrix, each entry the sum divided by
    the side, and multiplies that matrix by itself again and again. Every power keeps each entry at
    the sum divided by the side, so the score, the sum of the last power's entries, is the side times
    the features' sum: 1024 for features summing to one, exactly, since every value is a power of
    two.
    """
    out = bytearray()
    out += message_field(
        1, node("ReduceSum", ["features"], ["total"], "total", [attribute_int("keepdims", 1)])
    )
    out += message_field(1, node("Div", ["total", "side"], ["entry"], "entry"))
    out += message_field(1, node("Expand", ["entry", "matrix_shape"], ["power_1"], "spread"))
    for power in range(2, SLOW_PRODUCTS + 2):
        out += message_field(
            1,
            node(
                "MatMul",
                [f"power_{power - 1}", "power_1"],
                [f"power_{power}"],
                f"multiply_{power}",
            ),
        )
    out += message_field(
        1,
        node(
            "ReduceSum",
            [f"power_{SLOW_PRODUCTS + 1}"],
            ["matrix_sum"],
            "matrix_sum",
            [attribute_int("keepdims", 1)],
        ),
    )
    out += message_field(1, node("Reshape", ["matrix_sum", "score_shape"], ["score"], "score"))
    out += field_string(2, "nervix_slow_score")
    out += message_field(5, tensor_initializer("side", [1], [float(SLOW_MATRIX_SIDE)]))
    out += message_field(
        5, int64_initializer("matrix_shape", [2], [SLOW_MATRIX_SIDE, SLOW_MATRIX_SIDE])
    )
    out += message_field(5, int64_initializer("score_shape", [1], [1]))
    out += message_field(11, value_info("features", [2]))
    out += message_field(12, value_info("score", [1]))
    return bytes(out)


# The side of the table model's square table, and so of the matrix one run computes: 1,048,576 F32
# entries, 4 MiB, for each.
TABLE_SIDE = 1024


def table_score_graph() -> bytes:
    """Hold a known amount of weights, and compute in a known amount of working memory.

    The two features, whole numbers below the side, name two rows of the table. The run multiplies
    those rows' transpose by them, which gives a square matrix as large as the table. Every table
    entry is one divided by the side, so every matrix entry is two divided by the side squared and
    the matrix sums to two. The score is that sum times the features' sum, exactly, since every
    table entry is a power of two. ONNX Runtime reads the rows from the table as it stores them, so
    it keeps no packed copy of the weights.
    """
    out = bytearray()
    out += message_field(
        1, node("Cast", ["features"], ["rows"], "rows", [attribute_int("to", TENSOR_INT64)])
    )
    out += message_field(1, node("Gather", ["table", "rows"], ["taken"], "take"))
    out += message_field(1, node("Transpose", ["taken"], ["turned"], "turn"))
    out += message_field(1, node("MatMul", ["turned", "taken"], ["matrix"], "multiply"))
    out += message_field(
        1, node("ReduceSum", ["matrix"], ["two"], "sum", [attribute_int("keepdims", 1)])
    )
    out += message_field(
        1, node("ReduceSum", ["features"], ["total"], "total", [attribute_int("keepdims", 1)])
    )
    out += message_field(1, node("Mul", ["total", "two"], ["scaled"], "scale"))
    out += message_field(1, node("Reshape", ["scaled", "score_shape"], ["score"], "score"))
    out += field_string(2, "nervix_table_score")
    out += message_field(
        5, constant_initializer("table", [TABLE_SIDE, TABLE_SIDE], 1.0 / TABLE_SIDE)
    )
    out += message_field(5, int64_initializer("score_shape", [1], [1]))
    out += message_field(11, value_info("features", [2]))
    out += message_field(12, value_info("score", [1]))
    return bytes(out)


def model_proto(graph: bytes) -> bytes:
    opset_import = field_string(1, "") + field_varint(2, 13)
    return (
        field_varint(1, 8)
        + field_string(2, "nervix-test-generator")
        + message_field(7, graph)
        + message_field(8, opset_import)
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--output",
        default="tests/fixtures/onnx/simple_score.onnx",
        help="path to write the generated ONNX model",
    )
    parser.add_argument(
        "--alternate-output",
        default="tests/fixtures/onnx/alternate_score.onnx",
        help="path to write the generated alternate per-message ONNX model",
    )
    parser.add_argument(
        "--batch-output",
        default="tests/fixtures/onnx/batch_score.onnx",
        help="path to write the generated batched ONNX model",
    )
    parser.add_argument(
        "--f64-output",
        default="tests/fixtures/onnx/f64_score.onnx",
        help="path to write the generated unsupported-F64 ONNX model",
    )
    parser.add_argument(
        "--matrix-output",
        default="tests/fixtures/onnx/matrix_identity.onnx",
        help="path to write the generated multidimensional identity ONNX model",
    )
    parser.add_argument(
        "--dynamic-batch-output",
        default="tests/fixtures/onnx/dynamic_batch_score.onnx",
        help="path to write the generated dynamically shaped batched ONNX model",
    )
    parser.add_argument(
        "--scalar-output",
        default="tests/fixtures/onnx/scalar_identity.onnx",
        help="path to write the generated scalar identity ONNX model",
    )
    parser.add_argument(
        "--running-sum-output",
        default="tests/fixtures/onnx/running_sum.onnx",
        help="path to write the generated model with explicit running-sum state",
    )
    parser.add_argument(
        "--checked-running-sum-output",
        default="tests/fixtures/onnx/checked_running_sum.onnx",
        help="path to write the running-sum model that can refuse one row's score shape",
    )
    parser.add_argument(
        "--paired-running-sum-output",
        default="tests/fixtures/onnx/paired_running_sum.onnx",
        help="path to write the running-sum model that carries two named state values",
    )
    parser.add_argument(
        "--wide-running-sum-output",
        default="tests/fixtures/onnx/wide_running_sum.onnx",
        help="path to write the running-sum model whose state is 256 KiB wide",
    )
    parser.add_argument(
        "--slow-score-output",
        default="tests/fixtures/onnx/slow_score.onnx",
        help="path to write the per-message model whose every run keeps one CPU busy",
    )
    parser.add_argument(
        "--table-score-output",
        default="tests/fixtures/onnx/table_score.onnx",
        help="path to write the per-message model with 4 MiB of weights and of working memory",
    )
    args = parser.parse_args()

    weights, bias = train_linear_regressor()
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_bytes(
        model_proto(per_message_graph("nervix_per_message_score", weights, bias))
    )
    alternate_output = Path(args.alternate_output)
    alternate_output.parent.mkdir(parents=True, exist_ok=True)
    alternate_output.write_bytes(
        model_proto(
            per_message_graph(
                "nervix_alternate_per_message_score", ALTERNATE_WEIGHTS, ALTERNATE_BIAS
            )
        )
    )
    batch_output = Path(args.batch_output)
    batch_output.parent.mkdir(parents=True, exist_ok=True)
    batch_output.write_bytes(model_proto(batch_graph()))
    f64_output = Path(args.f64_output)
    f64_output.parent.mkdir(parents=True, exist_ok=True)
    f64_output.write_bytes(model_proto(f64_graph()))
    matrix_output = Path(args.matrix_output)
    matrix_output.parent.mkdir(parents=True, exist_ok=True)
    matrix_output.write_bytes(model_proto(matrix_graph()))
    dynamic_batch_output = Path(args.dynamic_batch_output)
    dynamic_batch_output.parent.mkdir(parents=True, exist_ok=True)
    dynamic_batch_output.write_bytes(model_proto(dynamic_batch_graph()))
    scalar_output = Path(args.scalar_output)
    scalar_output.parent.mkdir(parents=True, exist_ok=True)
    scalar_output.write_bytes(model_proto(scalar_graph()))
    running_sum_output = Path(args.running_sum_output)
    running_sum_output.parent.mkdir(parents=True, exist_ok=True)
    running_sum_output.write_bytes(model_proto(running_sum_graph()))
    checked_running_sum_output = Path(args.checked_running_sum_output)
    checked_running_sum_output.parent.mkdir(parents=True, exist_ok=True)
    checked_running_sum_output.write_bytes(model_proto(running_sum_graph(score_shape_from_features=True)))
    paired_running_sum_output = Path(args.paired_running_sum_output)
    paired_running_sum_output.parent.mkdir(parents=True, exist_ok=True)
    paired_running_sum_output.write_bytes(model_proto(paired_running_sum_graph()))
    wide_running_sum_output = Path(args.wide_running_sum_output)
    wide_running_sum_output.parent.mkdir(parents=True, exist_ok=True)
    wide_running_sum_output.write_bytes(model_proto(wide_running_sum_graph()))
    slow_score_output = Path(args.slow_score_output)
    slow_score_output.parent.mkdir(parents=True, exist_ok=True)
    slow_score_output.write_bytes(model_proto(slow_score_graph()))
    table_score_output = Path(args.table_score_output)
    table_score_output.parent.mkdir(parents=True, exist_ok=True)
    table_score_output.write_bytes(model_proto(table_score_graph()))
    print(f"wrote {output} weights={weights!r} bias={bias!r}")
    print(
        f"wrote {alternate_output} weights={ALTERNATE_WEIGHTS!r} bias={ALTERNATE_BIAS!r}"
    )
    print(f"wrote {batch_output}")
    print(f"wrote {f64_output}")
    print(f"wrote {matrix_output}")
    print(f"wrote {dynamic_batch_output}")
    print(f"wrote {scalar_output}")
    print(f"wrote {running_sum_output}")
    print(f"wrote {checked_running_sum_output}")
    print(f"wrote {paired_running_sum_output}")
    print(f"wrote {wide_running_sum_output}")
    print(f"wrote {slow_score_output}")


if __name__ == "__main__":
    main()
