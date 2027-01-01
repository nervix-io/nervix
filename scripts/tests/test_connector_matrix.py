"""The connector manual follows declarations and refuses unexplained differences."""

import copy
import contextlib
import io
import tempfile
import unittest
import subprocess
from pathlib import Path
from unittest import mock

from scripts import connector_matrix as matrix


def declarations():
    return {
        "ingest": [{
            "events": [],
            "entity": "KAFKA TOPIC", "connector": "KAFKA", "reference": "KAFKA client", "client": "KAFKA", "instancing": "per_partition",
            "locator": "TOPIC 'orders' (kafka_topic)", "options": [],
            "modes": ["NO ACK", "ACK SEQUENTIAL ACK TIMEOUT 5s"],
            "quiesce": ["SUSPEND"], "metadata": ["metadata.offset: I64 OPTIONAL"],
            "rate_limit": {"class": "pause_and_skip_return", "pause": ["NO ACK", "ACK SEQUENTIAL"],
                           "skip": ["NO ACK", "ACK SEQUENTIAL"], "refused": [], "pause_refusal": None,
                           "return_guarantee": "seeks each partition back to its earliest returned record"},
            "payload": ["payload.bytes: U64"],
            "headers": {"layout": "ordered_repeats", "names": "exact",
                        "layout_meaning": "every header in the order it was written",
                        "names_meaning": "a name matches only itself", "values": None,
                        "value_reading": None},
            "host": {"every_node": False, "drive": "reads",
                     "runs": ["the host reads one batch after another",
                              "unacknowledged intake flushes once its ingest group is full or idle",
                              "input taken in while paused is dispatched, because a pause reads nothing further"],
                     "resolver": "not used"},
            "position": "replayable",
            "confirmation": "answered",
            "external_outcomes": [],
            "answers": {"class": "classified",
                        "meaning": "the outcomes the entity declares classify the answers they name"},
            "bounds": {
                "buffers": [{"name": "prefetch_queue", "counting": "not measured", "owner": "consumer",
                             "holds": "messages prefetched per partition",
                             "bound": "driver default: queued.min.messages 100000; holds the peer back when full"}],
                "waits": [{"wait": "connection setup", "bound": "driver default: socket.connection.setup.timeout.ms, 30 s"}],
                "driver_limits": ["receive.message.max.bytes 100000000"],
                "deadline_keys": [],
            },
            "template": "CREATE KAFKA TOPIC INGESTOR <name>\n  FROM <client> TOPIC 'orders'\n  MODE <mode> ON QUIESCE <quiesce>\n  DECODE USING <codec> TO <relay> <route>;",
        }],
        "emit": [{
            "events": [],
            "entity": "KAFKA TOPIC", "connector": "KAFKA", "reference": "KAFKA client", "client": "KAFKA",
            "locator": "TOPIC orders (topic)", "options": [],
            "modes": ["NO_ACK RETRY POLICY BACKOFF 1s MAX 30s"],
            "headers": {"layout": "ordered_repeats", "names": "exact",
                        "layout_meaning": "every header in the order it was written",
                        "names_meaning": "a name matches only itself", "values": None,
                        "value_reading": None},
            "instancing": "INSTANCES <count> | INSTANCES PER PARTITION",
            "batch": "optional", "batch_maximum": None, "frame_limits": None,
            "body": "ENCODE USING <codec>", "batch_transformation": False,
            "envelope": [], "properties": [], "value_contract": None, "store_encodings": None,
            "answers": {"class": "classified",
                        "meaning": "the outcomes the entity declares classify the answers they name"},
            "external_code": {"space": "librdkafka error name",
                              "form": "upper-case words joined by underscores",
                              "example": "MSG_SIZE_TOO_LARGE"},
            "external_outcomes": [],
            "lost_in_flight": None,
            "bounds": {
                "buffers": [],
                "waits": [{"wait": "produce request", "bound": "`timeout_ms`; unbounded when omitted"}],
                "driver_limits": [],
                "deadline_keys": ["timeout_ms"],
            },
            "template": "CREATE EMITTER <name>\n  FROM <relay> TO KAFKA <client> TOPIC orders\n  MODE <mode> ENCODE USING <codec>\n  FLUSH IMMEDIATE;",
        }],
        "clients": [{"kind": "KAFKA", "pool": "unpooled", "config_owner": "driver", "options": [],
                     "keys": [{"name": "sasl.password", "written": "quoted", "presence": "optional", "type": "string",
                               "owner": "driver; best effort", "confidential": True, "file": "none",
                               "block": "CONFIG", "readers": None}],
                     "namespaces": ["all driver property names"], "reserved": ["group.id"],
                     "statement_keys": [], "secret_keys": None, "aliases": [],
                     "stripped_prefix": None, "constraints": []}],
    }


def reasons():
    return {"KAFKA TOPIC": {
        "envelope": "The topic emitter currently writes payloads and headers only.",
        "properties": "Kafka has no AMQP or MQTT property block.",
        "mirror": "Consumption tracks log offsets; publishing waits for producer reports.",
    }}


class ConnectorMatrixTests(unittest.TestCase):
    def test_lost_in_flight_follows_the_compiled_declaration(self):
        refused = "| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |"
        self.assertEqual(matrix.render_matrix(declarations(), reasons()).count(refused), 1)

        partial = declarations()
        partial["emit"][0]["lost_in_flight"] = {
            "unit": "the frames of one write", "modes": ["NO ACK"],
            "transports": {"key": "protocol", "choices": ["tcp", "tls"]},
            "actions": ["RESEND", "ASSUME DELIVERED", "FAIL"],
        }
        rendered = matrix.render_matrix(partial, reasons())
        self.assertIn(
            "| ON LOST IN FLIGHT | Required in `MODE NO ACK` over a client whose `protocol` is "
            "`tcp` or `tls`, refused elsewhere; the transfer unit is the frames of one write; "
            "actions `RESEND`, `ASSUME DELIVERED`, `FAIL`. |",
            rendered,
        )

    def test_external_outcomes_follow_the_compiled_declaration(self):
        outcomes = [
            {"answer": "403", "outcome": "misconfigured"},
            {"answer": "08006", "outcome": "transient"},
        ]
        rendered = "| External outcomes | `403`: misconfigured<br>`08006`: transient |"
        self.assertNotIn("External outcomes", matrix.render_matrix(declarations(), reasons()))

        emitter = declarations()
        emitter["emit"][0]["external_outcomes"] = outcomes
        self.assertEqual(matrix.render_matrix(emitter, reasons()).count(rendered), 1)

        # An emitter whose outside system answers with no code still states its outcomes.
        codeless = declarations()
        codeless["emit"][0]["external_code"] = None
        codeless["emit"][0]["external_outcomes"] = outcomes
        notes = reasons()
        notes["KAFKA TOPIC"]["external_code"] = "The broker answers with no code of its own."
        self.assertEqual(matrix.render_matrix(codeless, notes).count(rendered), 1)

        ingestor = declarations()
        ingestor["ingest"][0]["external_outcomes"] = outcomes
        self.assertEqual(matrix.render_matrix(ingestor, reasons()).count(rendered), 1)

    def test_an_entity_whose_peer_answers_nothing_states_it_as_its_external_outcomes(self):
        meaning = ("the peer answers nothing; every failed send or receive is transient, no answer "
                   "rejects a record or reports a misconfiguration, and no external entity is verified")
        rendered = f"| External outcomes | none: {meaning} |"
        surface = declarations()
        for side in ("ingest", "emit"):
            surface[side][0]["answers"] = {"class": "none", "meaning": meaning}
        surface["emit"][0]["external_code"] = None
        notes = reasons()
        notes["KAFKA TOPIC"]["external_code"] = "The peer answers nothing, so no answer carries a code."
        self.assertEqual(matrix.render_matrix(surface, notes).count(rendered), 2)

    def test_an_entity_whose_answers_judge_whole_operations_states_it_after_its_outcomes(self):
        meaning = ("every answer judges a whole operation, never a single record: no answer rejects "
                   "a record, and an answer no declared outcome names is transient")
        rendered = (f"| External outcomes | `403`: misconfigured<br>`503`: transient<br>"
                    f"whole_operation: {meaning} |")
        surface = declarations()
        surface["emit"][0]["answers"] = {"class": "whole_operation", "meaning": meaning}
        surface["emit"][0]["external_outcomes"] = [
            {"answer": "403", "outcome": "misconfigured"},
            {"answer": "503", "outcome": "transient"},
        ]
        self.assertEqual(matrix.render_matrix(surface, reasons()).count(rendered), 1)

    def test_the_host_policy_follows_the_declaration(self):
        surface = declarations()
        text = matrix.render_matrix(surface, reasons())
        self.assertIn("| Every live node | no; scheduled owner |", text)
        self.assertIn("| How the host runs it | the host reads one batch after another<br>"
                      "unacknowledged intake flushes once its ingest group is full or idle<br>"
                      "input taken in while paused is dispatched, because a pause reads nothing further |", text)
        self.assertIn("| Node resolver | not used |", text)
        surface["ingest"][0]["host"] = {"every_node": True, "drive": "requests",
                                        "runs": ["this node's listeners hand the host each request as it arrives"],
                                        "resolver": "required; the connector resolves every host it dials through it"}
        text = matrix.render_matrix(surface, reasons())
        self.assertIn("| Every live node | yes |", text)
        self.assertIn("| How the host runs it | this node's listeners hand the host each request as it arrives |", text)
        self.assertIn("| Node resolver | required; the connector resolves every host it dials through it |", text)

    def test_payload_facts_render_the_declared_required_counts(self):
        surface = declarations()
        surface["ingest"][0]["payload"] = ["payload.bytes: U64", "payload.rows: U64"]
        text = matrix.render_matrix(surface, reasons())
        self.assertIn("| Payload facts | payload.bytes: U64<br>payload.rows: U64 |", text)

    def test_connector_events_follow_each_sides_declaration(self):
        surface = declarations()
        surface["emit"][0]["events"] = ["published_without_subscribers"]
        ingest = matrix.manual(surface["ingest"][0], "ingest", reasons())
        emit = matrix.manual(surface["emit"][0], "emit", reasons())
        self.assertIn("| Connector events | None declared.", ingest)
        self.assertIn("| Connector events | `published_without_subscribers`", emit)
        self.assertIn("`published_without_subscribers`", matrix.render_matrix(surface, reasons()))

    def test_value_and_client_constraints_follow_the_compiled_declaration(self):
        surface = declarations()
        surface["emit"][0]["value_contract"] = {
            "fields": ["HISTOGRAM `count`: U64; required; the complete U64 range"],
            "attributes": "nested typed arrays; BYTES refused",
            "resource": "literal values only",
            "unsupported": ["OTLP/JSON: protobuf transports only"],
        }
        surface["clients"][0]["constraints"] = ["TLS files require https", "headers preserve percent escapes"]
        text = matrix.render_matrix(surface, reasons())
        for value in ["HISTOGRAM `count`: U64; required; the complete U64 range",
                      "nested typed arrays; BYTES refused", "literal values only",
                      "OTLP/JSON: protobuf transports only", "TLS files require https",
                      "headers preserve percent escapes"]:
            self.assertIn(value, text)
        surface["emit"][0]["value_contract"]["fields"] = ["HISTOGRAM `count`: U64; optional"]
        self.assertNotEqual(text, matrix.render_matrix(surface, reasons()))

    def test_driver_aliases_and_a_stripped_prefix_name_the_keys_a_client_refuses(self):
        surface = declarations()
        without = matrix.render_matrix(surface, reasons())
        self.assertNotIn("Refused driver name", without)
        surface["clients"][0]["aliases"] = [
            {"alias": "metadata.broker.list", "accepted": "bootstrap.servers"},
            {"alias": "request.required.acks", "accepted": "acks"},
        ]
        surface["clients"][0]["stripped_prefix"] = {"prefix": "topic.", "properties": ["topic.blacklist"]}
        text = matrix.render_matrix(surface, reasons())
        for value in ["| Refused driver name | Accepted name |",
                      "| `metadata.broker.list` | `bootstrap.servers` |",
                      "| `request.required.acks` | `acks` |",
                      "strips its `topic.` prefix from a key that names none of its own properties",
                      "whose names begin with it: `topic.blacklist`."]:
            self.assertIn(value, text)
        surface["clients"][0]["stripped_prefix"]["properties"] = []
        self.assertIn("whose names begin with it: none.", matrix.render_matrix(surface, reasons()))

    def test_a_reserved_key_a_statement_sets_names_its_clause(self):
        surface = declarations()
        self.assertNotIn("is set by a statement", matrix.render_matrix(surface, reasons()))
        surface["clients"][0]["statement_keys"] = [
            {"key": "group.id", "clause": "OFFSET BY CONSUMER GROUP on the ingestor"},
        ]
        self.assertIn("`group.id` is set by a statement: write OFFSET BY CONSUMER GROUP on the ingestor.",
                      matrix.render_matrix(surface, reasons()))

    def test_scoped_keys_name_their_block_and_actual_entities(self):
        surface = declarations()
        key = surface["clients"][0]["keys"][0]
        surface["clients"][0]["keys"] = [
            {**key, "name": "fetch.max.bytes", "block": "INGESTOR",
             "readers": [{"side": "ingest", "entity": "KAFKA TOPIC"}]},
            {**key, "name": "queue.buffering.max.kbytes", "block": "EMITTER",
             "readers": [{"side": "emit", "entity": "KAFKA TOPIC"}]},
            {**key, "name": "receive.message.max.bytes"},
        ]
        text = matrix.render_matrix(surface, reasons())
        self.assertIn("| `fetch.max.bytes` | quoted | `INGESTOR` | `KAFKA TOPIC` ingestor |", text)
        self.assertIn("| `queue.buffering.max.kbytes` | quoted | `EMITTER` | `KAFKA TOPIC` emitter |", text)
        self.assertIn("| `receive.message.max.bytes` | quoted | `CONFIG` | every use of this block |", text)

    def test_a_key_with_an_incompatible_reader_is_refused(self):
        surface = declarations()
        key = surface["clients"][0]["keys"][0]
        key["block"] = "INGESTOR"
        key["readers"] = [{"side": "emit", "entity": "KAFKA TOPIC"}]
        with self.assertRaisesRegex(ValueError, "declares an incompatible reader"):
            matrix.render_matrix(surface, reasons())
        key["readers"] = [{"side": "ingest", "entity": "KAFKA LISTENER"}]
        with self.assertRaisesRegex(ValueError, "declares an incompatible reader"):
            matrix.render_matrix(surface, reasons())

    def test_a_row_store_states_what_it_holds_at_the_top_level_and_in_a_list(self):
        surface = declarations()
        text = matrix.render_matrix(surface, reasons())
        self.assertNotIn("VALUES held", text)
        surface["emit"][0]["store_encodings"] = {
            "top_level": ["`F64`: double; finite values; NaN and infinities are refused"],
            "list": "recursive JSON text",
            "elements": ["`DURATION`: refused when the statement is created: no JSON value holds it"],
        }
        text = matrix.render_matrix(surface, reasons())
        self.assertIn("| VALUES held at the top level | `F64`: double; finite values; NaN and "
                      "infinities are refused |", text)
        self.assertIn("| VALUES held in a list (recursive JSON text) | `DURATION`: refused when "
                      "the statement is created: no JSON value holds it |", text)

    def test_declared_frame_limits_replace_the_absent_protocol_maximum(self):
        surface = declarations()
        text = matrix.render_matrix(surface, reasons())
        self.assertIn("No additional protocol maximum is declared", text)
        self.assertNotIn("Frame limits", text)

        surface["emit"][0]["frame_limits"] = [
            "udp: a payload of at most 65,507 bytes in one datagram",
            "non-transparent framing: a payload without LF",
        ]
        text = matrix.render_matrix(surface, reasons())
        self.assertIn("| Frame limits | udp: a payload of at most 65,507 bytes in one datagram"
                      "<br>non-transparent framing: a payload without LF |", text)
        self.assertIn("A batch is written as one frame within the frame limits", text)
        self.assertNotIn("No additional protocol maximum is declared", text)

    def test_emitter_instancing_states_the_declared_capability_or_its_reason(self):
        surface = declarations()
        text = matrix.render_matrix(surface, reasons())
        self.assertIn("| Instancing | INSTANCES &lt;count&gt; \\| INSTANCES PER PARTITION |", text)

        surface["emit"][0]["instancing"] = "single: commit through one table writer"
        text = matrix.render_matrix(surface, reasons())
        self.assertIn("| Instancing | single: commit through one table writer |", text)

    def test_compiled_export_is_atomic_and_keeps_the_previous_complete_input_on_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "declarations.json"
            path.write_text("current complete input")
            with mock.patch.object(matrix.subprocess, "run", side_effect=subprocess.CalledProcessError(1, "cargo")):
                with self.assertRaises(subprocess.CalledProcessError):
                    matrix.export_declarations(path)
            self.assertEqual(path.read_text(), "current complete input")
            self.assertEqual(list(path.parent.iterdir()), [path])

            def compiled(command, *, cwd, stdout, check):
                self.assertEqual(command, ["cargo", "run", "--quiet", "--package", "nervix-models", "--example", "connector_capabilities"])
                self.assertEqual(cwd, matrix.ROOT)
                self.assertTrue(check)
                stdout.write(b'{"current": "declaration"}')

            with mock.patch.object(matrix.subprocess, "run", side_effect=compiled):
                matrix.export_declarations(path)
            self.assertEqual(path.read_text(), '{"current": "declaration"}')
            self.assertEqual(list(path.parent.iterdir()), [path])

    def test_renders_all_declared_fields_and_explains_absence(self):
        text = matrix.render_matrix(declarations(), reasons())
        for value in ["KAFKA TOPIC", "metadata.offset: I64 OPTIONAL", "replayable", "answered",
                      "kafka_topic", "ACK SEQUENTIAL ACK TIMEOUT 5s", "unpooled", "driver",
                      "producer reports", "no AMQP or MQTT",
                      "sasl.password", "driver; best effort", "all driver property names", "Reserved keys: `group.id`",
                      "`prefetch_queue` (not measured, owned by consumer): messages prefetched per partition: driver default: "
                      "queued.min.messages 100000",
                      "receive.message.max.bytes 100000000", "produce request: `timeout_ms`",
                      "`STALLED PEER timeout_ms`", "holds no buffer between its transport",
                      "no client deadline key bounds a wait",
                      "`write_header`; `ordered_repeats`, exact names: every header in the order "
                      "it was written; a name matches only itself",
                      "| External code (`error.external_code`) | librdkafka error name: upper-case "
                      "words joined by underscores; for example `MSG_SIZE_TOO_LARGE` |"]:
            self.assertIn(value, text)

    def test_an_emitter_without_an_external_code_needs_a_reason(self):
        surface = declarations()
        surface["emit"][0]["external_code"] = None
        with self.assertRaisesRegex(ValueError, "external_code"):
            matrix.render_matrix(surface, reasons())
        notes = reasons()
        notes["KAFKA TOPIC"]["external_code"] = "The broker answers with no code of its own."
        text = matrix.render_matrix(surface, notes)
        self.assertIn("| External code (`error.external_code`) | Not offered: The broker answers "
                      "with no code of its own. |", text)
        with self.assertRaisesRegex(ValueError, "external_code"):
            matrix.render_matrix(declarations(), notes)

    def test_header_models_group_each_side_and_absent_headers_need_a_reason(self):
        surface = declarations()
        surface["emit"][0]["headers"] = {
            "layout": "last_wins", "names": "lowercase",
            "layout_meaning": "one value per name", "names_meaning": "names are lowercased",
            "values": None, "value_reading": None}
        headers = matrix.header_models_table(surface)
        self.assertIn("| `last_wins`, lowercase names | None | `KAFKA TOPIC` | one value per name; "
                      "names are lowercased |", headers)
        self.assertIn("| `ordered_repeats`, exact names | `KAFKA TOPIC` | None |", headers)
        self.assertIn("headers", matrix.mirror(surface, "ingest", surface["ingest"][0], reasons()))
        surface["emit"][0]["headers"] = None
        self.assertIn("`KAFKA TOPIC` refuse `write_header`: their records write no headers of their own.",
                      matrix.side_headers(surface, "emit"))
        with self.assertRaisesRegex(ValueError, "emit_headers"):
            matrix.render_matrix(surface, reasons())
        notes = reasons()
        notes["KAFKA TOPIC"]["emit_headers"] = "This emitter writes no transport headers."
        text = matrix.render_matrix(surface, notes)
        self.assertIn("Not offered: This emitter writes no transport headers.", text)

    def test_typed_header_values_name_what_carries_each_type_and_group_apart_from_text(self):
        surface = declarations()
        surface["ingest"][0]["headers"]["layout"] = "last_wins"
        surface["emit"][0]["headers"] = {
            "layout": "last_wins", "names": "exact",
            "layout_meaning": "every header in the order it was written",
            "names_meaning": "a name matches only itself",
            "values": "STRING as String; I64 as Number; BYTES as Binary", "value_reading": None}
        headers = matrix.header_models_table(surface)
        self.assertIn("| `last_wins`, exact names | `KAFKA TOPIC` | None |", headers)
        self.assertIn("| `last_wins`, exact names; STRING as String; I64 as Number; BYTES as Binary "
                      "| None | `KAFKA TOPIC` | every header in the order it was written; a name "
                      "matches only itself; a value's exact type decides the type it travels as |",
                      headers)
        self.assertIn("| `KAFKA TOPIC` | `last_wins`, exact names; STRING as String; I64 as Number; "
                      "BYTES as Binary |", matrix.side_headers(surface, "emit"))

    def test_header_value_reading_is_shown_for_only_the_side_that_declares_it(self):
        surface = declarations()
        value_reading = "A null value reads as an empty string."
        surface["ingest"][0]["headers"]["value_reading"] = value_reading

        groups = matrix.header_models_table(surface)
        self.assertIn("| `ordered_repeats`, exact names | `KAFKA TOPIC` | None |", groups)
        self.assertIn("| `ordered_repeats`, exact names | None | `KAFKA TOPIC` |", groups)
        self.assertEqual(groups.count(value_reading), 1)
        self.assertIn(value_reading, matrix.side_headers(surface, "ingest"))
        self.assertNotIn(value_reading, matrix.side_headers(surface, "emit"))
        self.assertEqual(matrix.render_matrix(surface, reasons()).count(value_reading), 1)

    def test_each_absence_and_mirror_requires_a_nonempty_reason(self):
        for field in reasons()["KAFKA TOPIC"]:
            with self.subTest(field=field):
                notes = reasons()
                del notes["KAFKA TOPIC"][field]
                with self.assertRaisesRegex(ValueError, field):
                    matrix.render_matrix(declarations(), notes)
        notes = reasons()
        notes["KAFKA TOPIC"]["mirror"] = "   "
        with self.assertRaisesRegex(ValueError, "mirror"):
            matrix.render_matrix(declarations(), notes)

    def test_rejects_stale_explanations_and_duplicate_entities(self):
        notes = reasons()
        notes["KAFKA TOPIC"]["metadata"] = "Not exposed."
        with self.assertRaisesRegex(ValueError, "metadata"):
            matrix.render_matrix(declarations(), notes)
        surface = declarations()
        surface["ingest"].append(copy.deepcopy(surface["ingest"][0]))
        with self.assertRaisesRegex(ValueError, "duplicate"):
            matrix.render_matrix(surface, reasons())

    def test_declared_change_invalidates_generated_output(self):
        surface = declarations()
        before = matrix.render_matrix(surface, reasons())
        surface["ingest"][0]["confirmation"] = "written"
        after = matrix.render_matrix(surface, reasons())
        self.assertNotEqual(before, after)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "matrix.md").write_text(before)
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertFalse(matrix.publish(root, {"matrix.md": after}, check=True))
            self.assertEqual((root / "matrix.md").read_text(), before)
            self.assertTrue(matrix.publish(root, {"matrix.md": after}, check=False))
            self.assertTrue(matrix.publish(root, {"matrix.md": after}, check=True))

    def test_generated_regions_preserve_prose_and_refuse_missing_or_duplicate_markers(self):
        text = "Before\n<!-- connector-matrix:sample:start -->\nstale\n<!-- connector-matrix:sample:end -->\nAfter\n"
        self.assertEqual(matrix.region(text, "sample", "current\n"), text.replace("stale", "current"))
        for invalid in ["", text + text, text.replace(":end", ":finish")]:
            with self.subTest(invalid=invalid):
                with self.assertRaisesRegex(ValueError, "sample"):
                    matrix.region(invalid, "sample", "current\n")

    def test_markdown_cells_preserve_pipes_and_newlines(self):
        self.assertEqual(matrix.cell("x | y\nz"), "x \\| y<br>z")
        self.assertEqual(matrix.cell("SCHEMA <schema> & VALUES"), "SCHEMA &lt;schema&gt; &amp; VALUES")

    def test_refuses_empty_exports_and_duplicate_clients(self):
        for family in ("ingest", "emit", "clients"):
            surface = declarations()
            surface[family] = []
            with self.assertRaisesRegex(ValueError, family):
                matrix.render_matrix(surface, reasons())
        surface = declarations()
        surface["clients"].append(surface["clients"][0])
        with self.assertRaisesRegex(ValueError, "duplicate client"):
            matrix.render_matrix(surface, reasons())

    def test_all_manual_regions_and_acknowledgement_membership_follow_the_export(self):
        surface = declarations()
        policy = {"position": {"replayable": "Positions can be replayed."},
                  "confirmation": {"answered": "The transport answered."},
                  "rate_limit": {"pause_and_skip_return": "The transport keeps what the host returns."}}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "docs/src").mkdir(parents=True)
            for path, names in {
                "ingestors.md": ["ingest-kafka-topic", "instancing", "rate-limit", "ingest-headers"],
                "emitters.md": ["emit-kafka-topic", "emit-headers"],
                "connector-contract.md": ["position", "confirmation", "headers"],
            }.items():
                content = "Retained prose\n" + "\n".join(
                    f"<!-- connector-matrix:{name}:start -->\nstale\n<!-- connector-matrix:{name}:end -->"
                    for name in names)
                (root / "docs/src" / path).write_text(content)
            output = matrix.documents(root, surface, reasons(), policy)
            self.assertEqual(len(output), 4)
            self.assertIn(surface["emit"][0]["template"], output["docs/src/emitters.md"])
            self.assertIn("`answered` | `KAFKA TOPIC`", output["docs/src/connector-contract.md"])
            self.assertIn("| `ordered_repeats`, exact names | `KAFKA TOPIC` | `KAFKA TOPIC` |",
                          output["docs/src/connector-contract.md"])
            self.assertIn("Retained prose", output["docs/src/ingestors.md"])
            self.assertIn("| `KAFKA TOPIC` | `ordered_repeats`, exact names | every header in the "
                          "order it was written; a name matches only itself |",
                          output["docs/src/emitters.md"])
            self.assertIn("| `KAFKA TOPIC` | `NO ACK`, `ACK SEQUENTIAL` | `NO ACK`, `ACK SEQUENTIAL` | None | The transport keeps "
                          "what the host returns. |", output["docs/src/ingestors.md"])
            policy["rate_limit"]["unheld"] = "Not declared by this export."
            with self.assertRaisesRegex(ValueError, "rate_limit"):
                matrix.documents(root, surface, reasons(), policy)
            del policy["rate_limit"]["unheld"]
            policy["confirmation"]["undeclared"] = "Not declared by this export."
            with self.assertRaisesRegex(ValueError, "confirmation"):
                matrix.documents(root, surface, reasons(), policy)

    def test_rate_limit_text_states_where_the_declaration_takes_the_clause(self):
        self.assertEqual(
            matrix.rate_limit_text({
                "class": "pause_and_skip_return", "pause": ["NO ACK"], "skip": ["NO ACK"],
                "refused": [], "pause_refusal": None,
                "return_guarantee": "seeks each partition back to its earliest returned record",
            }),
            "Accepts `PAUSE` in `NO ACK`; accepts `SKIP` in `NO ACK`. "
            "Returns read messages on `PAUSE`: seeks each partition back to its earliest returned record.")
        self.assertEqual(
            matrix.rate_limit_text({
                "class": "pause_in_return", "pause": ["ACK SEQUENTIAL"],
                "skip": ["ACK SEQUENTIAL", "NO ACK"], "refused": [],
                "pause_refusal": "In NO ACK the broker deletes a delivery when it sends it",
                "return_guarantee": "cancels the consumer and requeues returned deliveries",
            }),
            "Accepts `PAUSE` in `ACK SEQUENTIAL`; accepts `SKIP` in `ACK SEQUENTIAL`, `NO ACK`. "
            "Returns read messages on `PAUSE`: cancels the consumer and requeues returned deliveries. "
            "Refuses `PAUSE` elsewhere: In NO ACK the broker deletes a delivery when it sends it.")
        self.assertEqual(
            matrix.rate_limit_text({
                "class": "unheld", "pause": [], "skip": [], "refused": ["NO ACK"],
                "pause_refusal": None,
            }),
            "Refuses `RATE LIMIT` in `NO ACK`.")
        self.assertEqual(
            matrix.rate_limit_text({
                "class": "paced", "pause": [], "skip": [], "refused": ["NO ACK"],
                "pause_refusal": None,
            }),
            "Refused: the entity reads on its `EVERY` cadence.")


if __name__ == "__main__":
    unittest.main()
