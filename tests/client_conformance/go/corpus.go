package main

// The corpus mode: decodes every frame of the checked-in conformance corpus the Rust encoder
// wrote and prints the corpus report, which the scenario compares with the report checked in
// beside the frames.

import (
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"

	flatbuffers "github.com/google/flatbuffers/go"
	session "nervix.dev/conformance/nervix/session"
)

const openedFrame = "server_subscription_opened.nxsm"

func text(value []byte) string { return "str:" + hex.EncodeToString(value) }

func orNone(value []byte) string {
	if value == nil {
		return "none"
	}
	return string(value)
}

func optionalText(value []byte) string {
	if value == nil {
		return "none"
	}
	return text(value)
}

func choiceValue(kind session.ChoiceValue, table tableOf) (string, error) {
	switch kind {
	case session.ChoiceValueDomainPaceVariant:
		value := new(session.DomainPaceVariant)
		value.Init(table.Bytes, table.Pos)
		pace := value.Value()
		if pace == nil {
			return "", errors.New("a domain pace choice has no value")
		}
		return "pace:" + session.EnumNamesDomainPaceChoice[*pace], nil
	case session.ChoiceValuePlacementPolicyVariant:
		value := new(session.PlacementPolicyVariant)
		value.Init(table.Bytes, table.Pos)
		policy := value.Value()
		if policy == nil {
			return "", errors.New("a placement choice has no value")
		}
		return "placement:" + session.EnumNamesPlacementPolicyChoice[*policy], nil
	case session.ChoiceValueDomainChoiceReference:
		value := new(session.DomainChoiceReference)
		value.Init(table.Bytes, table.Pos)
		return "domain:" + string(value.Domain()), nil
	case session.ChoiceValueResourceChoiceReference:
		value := new(session.ResourceChoiceReference)
		value.Init(table.Bytes, table.Pos)
		return "resource:" + string(value.Resource()), nil
	case session.ChoiceValueResourceVersionNumber:
		value := new(session.ResourceVersionNumber)
		value.Init(table.Bytes, table.Pos)
		return fmt.Sprintf("resource-version:%d", value.Version()), nil
	case session.ChoiceValueLatestResourceVersion:
		return "resource-version:LATEST", nil
	case session.ChoiceValueModelChoiceReference:
		value := new(session.ModelChoiceReference)
		value.Init(table.Bytes, table.Pos)
		node := value.Node(nil)
		if node == nil || node.Kind() == nil {
			return "", errors.New("a model choice has no typed node reference")
		}
		return fmt.Sprintf("model:%s/%s", strings.ToLower(session.EnumNamesModelKind[*node.Kind()]), node.Name()), nil
	case session.ChoiceValueFieldChoiceReference:
		value := new(session.FieldChoiceReference)
		value.Init(table.Bytes, table.Pos)
		return "field:" + string(value.Field()), nil
	}
	return "", fmt.Errorf("undeclared choice value %d", kind)
}

// clockLine renders a domain clock as the serving node has it installed.
func clockLine(clock *session.DomainClockObservation) (string, error) {
	generation := clock.Generation()
	switch clock.StateType() {
	case session.DomainClockObservedStateStoppedDomainClock:
		return fmt.Sprintf("CLOCK generation=%d state=stopped", generation), nil
	case session.DomainClockObservedStateUninstalledDomainClock:
		return fmt.Sprintf("CLOCK generation=%d state=uninstalled", generation), nil
	case session.DomainClockObservedStateUnpacedDomainClock:
		return fmt.Sprintf("CLOCK generation=%d state=unpaced", generation), nil
	case session.DomainClockObservedStatePacedDomainClock:
		paced := new(session.PacedDomainClock)
		if err := union(clock.State, paced); err != nil {
			return "", err
		}
		rate := paced.TimeRate()
		if paced.PeriodNanos() == 0 || rate == nil {
			return "", errors.New("a paced clock lacks its period or rate")
		}
		return fmt.Sprintf(
			"CLOCK generation=%d state=paced period=%d skew=%d origin=%d anchor=%d rate=f64:%016x",
			generation, paced.PeriodNanos(), paced.SkewNanos(), paced.LogicalOriginUnixNanos(),
			paced.UtcAnchorUnixNanos(), math.Float64bits(*rate)), nil
	}
	return "", fmt.Errorf("undeclared domain clock state %d", clock.StateType())
}

func frameRoot(frame []byte, identifier string) error {
	if len(frame) < 8 || string(frame[4:8]) != identifier {
		return fmt.Errorf("the frame lacks the %s identifier", identifier)
	}
	return nil
}

// reply reads the reply a server frame holds.
func reply(frame []byte) (*session.Reply, error) {
	if err := frameRoot(frame, "NXEL"); err != nil {
		return nil, err
	}
	message := session.GetRootAsServerMessage(frame, 0)
	if message.BodyType() != session.ServerBodyReply {
		return nil, errors.New("the frame holds no reply")
	}
	value := new(session.Reply)
	return value, union(message.Body, value)
}

// schemaLines reads the opened subscription of a reply and the report lines of its schema.
func schemaLines(frame []byte) (*session.SubscriptionOpened, []field, []field, []string, error) {
	value, err := reply(frame)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	outcome := new(session.SubscribeOutcome)
	if value.BodyType() != session.ReplyBodySubscribeOutcome || union(value.Body, outcome) != nil {
		return nil, nil, nil, nil, errors.New("the reply opens no subscription")
	}
	opened := new(session.SubscriptionOpened)
	if outcome.DispositionType() != session.SubscribeDispositionSubscriptionOpened ||
		union(outcome.Disposition, opened) != nil {
		return nil, nil, nil, nil, errors.New("the subscription did not open")
	}
	schema := opened.Schema(nil)
	if schema == nil {
		return nil, nil, nil, nil, errors.New("the opened subscription has no schema")
	}
	fields, keys, lines, err := rowSchemaLines(schema)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	return opened, fields, keys, lines, nil
}

// rowSchemaLines renders a row schema: a FIELD line per field, then the branch and a KEY line per
// branch key field when the relay is parametrized.
func rowSchemaLines(schema *session.RowSchema) ([]field, []field, []string, error) {
	var fields, keys []field
	var lines []string
	for index := 0; index < schema.FieldsLength(); index++ {
		row := new(session.RowField)
		schema.Fields(row, index)
		parsed, err := readField(row)
		if err != nil {
			return nil, nil, nil, err
		}
		fields = append(fields, parsed)
		lines = append(lines, parsed.line("FIELD"))
	}
	if parametrization := schema.Parametrization(nil); parametrization != nil {
		lines = append(lines, "PARAMETRIZER "+string(parametrization.Parametrizer()))
		for index := 0; index < parametrization.FieldsLength(); index++ {
			row := new(session.RowField)
			parametrization.Fields(row, index)
			parsed, err := readField(row)
			if err != nil {
				return nil, nil, nil, err
			}
			keys = append(keys, parsed)
			lines = append(lines, parsed.line("KEY"))
		}
	}
	return fields, keys, lines, nil
}

// diagnosticLine renders one diagnostic and its span, or none when it names no position.
func diagnosticLine(diagnostic *session.Diagnostic) string {
	span := "none"
	if location := diagnostic.Span(nil); location != nil {
		span = fmt.Sprintf("%d..%d", location.Start(), location.End())
	}
	return fmt.Sprintf("DIAGNOSTIC span=%s message=%s", span, text(diagnostic.Message()))
}

// commandLines renders one command outcome, its first line after head.
func commandLines(head string, outcome *session.CommandOutcome) ([]string, error) {
	origin := outcome.Origin()
	if origin == nil {
		return nil, errors.New("a command outcome has no origin")
	}
	name, known := dispositions[outcome.DispositionType()]
	if !known {
		return nil, fmt.Errorf("undeclared command disposition %d", outcome.DispositionType())
	}
	lines := []string{fmt.Sprintf("%s %s reference=%s origin=%s message=%s", head, name,
		outcome.ExecutionReference(), session.EnumNamesOutcomeOrigin[*origin], text(outcome.Message()))}
	for index := 0; index < outcome.DiagnosticsLength(); index++ {
		diagnostic := new(session.Diagnostic)
		outcome.Diagnostics(diagnostic, index)
		lines = append(lines, diagnosticLine(diagnostic))
	}
	switch outcome.DispositionType() {
	case session.CommandDispositionUserNotFound:
		refused := new(session.UserNotFound)
		if err := union(outcome.Disposition, refused); err != nil {
			return nil, err
		}
		lines = append(lines, "USER_NOT_FOUND name="+string(refused.Name()))
	case session.CommandDispositionPasswordProfileRefused:
		refused := new(session.PasswordProfileRefused)
		if err := union(outcome.Disposition, refused); err != nil {
			return nil, err
		}
		reason := refused.Reason()
		if reason == nil {
			return nil, errors.New("a password profile refusal has no reason")
		}
		lines = append(lines, "PASSWORD_PROFILE_REFUSED reason="+session.EnumNamesPasswordProfileRefusal[*reason])
	case session.CommandDispositionUserAccessSelfTarget:
		refused := new(session.UserAccessSelfTarget)
		if err := union(outcome.Disposition, refused); err != nil {
			return nil, err
		}
		lines = append(lines, "USER_ACCESS_SELF_TARGET name="+string(refused.Name()))
	case session.CommandDispositionLastEnabledUser:
		lines = append(lines, "LAST_ENABLED_USER")
	case session.CommandDispositionLeaderRedirect:
		redirect := new(session.LeaderRedirect)
		if err := union(outcome.Disposition, redirect); err != nil {
			return nil, err
		}
		if leader := redirect.Leader(nil); leader != nil {
			lines = append(lines, fmt.Sprintf("LEADER node=%s grpc=%s console=%s", leader.Node(),
				orNone(leader.GrpcUri()), orNone(leader.WebConsoleUri())))
		} else {
			lines = append(lines, "LEADER none")
		}
	case session.CommandDispositionOutcomeUnknown:
		unknown := new(session.OutcomeUnknown)
		if err := union(outcome.Disposition, unknown); err != nil {
			return nil, err
		}
		cause := unknown.Cause()
		if cause == nil {
			return nil, errors.New("an unknown outcome has no cause")
		}
		lines = append(lines, "UNKNOWN cause="+session.EnumNamesUnknownOutcomeCause[*cause])
	}
	if archive := outcome.Backup(nil); archive != nil {
		backup, err := backupLines(archive)
		if err != nil {
			return nil, err
		}
		lines = append(lines, backup...)
	}
	if report := outcome.Restore(nil); report != nil {
		restore, err := restoreReportLines(report)
		if err != nil {
			return nil, err
		}
		lines = append(lines, restore...)
	}
	if report := outcome.DropReport(nil); report != nil {
		dropped, err := dropReportLines(report)
		if err != nil {
			return nil, err
		}
		lines = append(lines, dropped...)
	}
	if report := outcome.StopReport(nil); report != nil {
		stopped, err := stopReportLines(report)
		if err != nil {
			return nil, err
		}
		lines = append(lines, stopped...)
	}
	if report := outcome.StateChange(nil); report != nil {
		changed, err := stateChangeLines(report)
		if err != nil {
			return nil, err
		}
		lines = append(lines, changed...)
	}
	if warnings := outcome.MemoryWarnings(nil); warnings != nil {
		warned, err := memoryWarningLines(warnings)
		if err != nil {
			return nil, err
		}
		lines = append(lines, warned...)
	}
	if memory := outcome.DomainMemory(nil); memory != nil {
		held, err := domainMemoryLines(memory)
		if err != nil {
			return nil, err
		}
		lines = append(lines, held...)
	}
	if status := outcome.ClusterStatus(nil); status != nil {
		answered, err := clusterStatusLines(status)
		if err != nil {
			return nil, err
		}
		lines = append(lines, answered...)
	}
	if report := outcome.SyncReport(nil); report != nil {
		synced, err := syncReportLines(report)
		if err != nil {
			return nil, err
		}
		lines = append(lines, synced...)
	}
	if state := outcome.State(nil); state != nil {
		inspected, err := stateInspectionLines(state)
		if err != nil {
			return nil, err
		}
		lines = append(lines, inspected...)
	}

	if labels := outcome.EntityLabels(nil); labels != nil {
		inspected, err := entityLabelLines(labels)
		if err != nil {
			return nil, err
		}
		lines = append(lines, inspected...)
	}
	if users := outcome.UserInspection(nil); users != nil {
		inspected, err := userInspectionLines(users)
		if err != nil {
			return nil, err
		}
		lines = append(lines, inspected...)
	}
	if nodes := outcome.NodeInspection(nil); nodes != nil {
		inspected, err := nodeInspectionLines(nodes)
		if err != nil {
			return nil, err
		}
		lines = append(lines, inspected...)
	}

	return lines, nil
}

// producerLines renders an opened producer and the input schema its batches carry.
func producerLines(id uint64, opened *session.ProducerOpened, message []byte) ([]string, error) {
	contract := opened.Contract(nil)
	if contract == nil || contract.BytesLength() != 32 {
		return nil, errors.New("an opened producer's contract is not a 32-byte fingerprint")
	}
	if opened.AttachmentLength() != 16 {
		return nil, errors.New("an opened producer's attachment is not 16 bytes")
	}
	window := ""
	switch opened.WindowType() {
	case session.ProducerWindowSequentialProducerWindow:
		window = "sequential"
	case session.ProducerWindowParallelProducerWindow:
		parallel := new(session.ParallelProducerWindow)
		if err := union(opened.Window, parallel); err != nil {
			return nil, err
		}
		window = fmt.Sprintf("parallel:%d", parallel.Max())
	default:
		return nil, fmt.Errorf("undeclared producer window %d", opened.WindowType())
	}
	admission := opened.Admission()
	if admission == nil {
		return nil, errors.New("an opened producer has no admission state")
	}
	lines := []string{fmt.Sprintf(
		"REPLY %d INGESTOR_OPENED domain=%s ingestor=%s generation=%d contract=%s attachment=%s "+
			"window=%s ack_timeout=%d retry=%d/%d granted=%d/%d max_batch=%d/%d admission=%s message=%s",
		id, opened.Domain(), opened.Ingestor(), opened.Generation(),
		hex.EncodeToString(contract.BytesBytes()), hex.EncodeToString(opened.AttachmentBytes()), window,
		opened.AckTimeoutNanos(), opened.RetryBackoffNanos(), opened.RetryMaxBackoffNanos(),
		opened.GrantedBatches(), opened.GrantedBytes(), opened.MaxBatchBytes(), opened.MaxBatchRows(),
		session.EnumNamesProducerAdmission[*admission], text(message))}
	for index := 0; index < opened.FieldsLength(); index++ {
		row := new(session.RowField)
		opened.Fields(row, index)
		parsed, err := readField(row)
		if err != nil {
			return nil, err
		}
		lines = append(lines, parsed.line("FIELD"))
	}
	return lines, nil
}

// restoreReportLines renders what a restore applied, or for a dry run would apply.
func restoreReportLines(report *session.RestoreReport) ([]string, error) {
	mode := report.Mode()
	digest := report.Digest(nil)
	if mode == nil || report.TotalBytes() == 0 || digest == nil || digest.BytesLength() != 32 {
		return nil, errors.New("a restore report lacks its mode, size or digest")
	}
	users := "none"
	if restored := report.Users(nil); restored != nil {
		users = fmt.Sprintf("created:%d,skipped:%d,replaced:%d", restored.Created(),
			restored.Skipped(), restored.Replaced())
	}
	lines := []string{fmt.Sprintf("RESTORE mode=%s total_bytes=%d digest=%s captured_at=%d users=%s",
		session.EnumNamesRestoreMode[*mode], report.TotalBytes(),
		hex.EncodeToString(digest.BytesBytes()), report.CapturedAt(), users)}
	for index := 0; index < report.DomainsLength(); index++ {
		domain := new(session.RestoredDomain)
		if !report.Domains(domain, index) {
			return nil, errors.New("a restored domain is missing")
		}
		planned := "none"
		if domain.PlannedModels(nil) != nil {
			planned = "present"
		}
		lines = append(lines, fmt.Sprintf(
			"RESTORE_DOMAIN source=%s domain=%s resource_versions=%d models=%d planned_models=%s",
			domain.Source(), domain.Domain(), domain.ResourceVersions(), domain.Models(), planned))
		if warnings := domain.AppliedMemoryWarnings(nil); warnings != nil {
			warned, err := memoryWarningLines(warnings)
			if err != nil {
				return nil, err
			}
			lines = append(lines, warned...)
		}
	}
	for index := 0; index < report.StepsLength(); index++ {
		step := new(session.RestoreStepReport)
		if !report.Steps(step, index) {
			return nil, errors.New("a restore step is missing")
		}
		kind := step.Kind()
		outcome := step.Outcome()
		if kind == nil || outcome == nil {
			return nil, errors.New("a restore step lacks its kind or outcome")
		}
		domain := step.Domain()
		if (*kind == session.RestoreStepKindUsers) != (domain == nil) {
			return nil, errors.New("a restore step names a domain exactly when it changes one")
		}
		lines = append(lines, fmt.Sprintf("RESTORE_STEP kind=%s domain=%s outcome=%s",
			session.EnumNamesRestoreStepKind[*kind], orNone(domain),
			session.EnumNamesRestoreStepOutcome[*outcome]))
	}
	return lines, nil
}

// entityText renders a reference to one entity as its kind and its name.
func entityText(entity *session.NodeRef) (string, error) {
	if entity == nil || entity.Kind() == nil {
		return "", errors.New("an entity reference lacks its kind")
	}
	return fmt.Sprintf("%s/%s", session.EnumNamesModelKind[*entity.Kind()], entity.Name()), nil
}

// clusterStatusLines renders the node that answered a cluster status, the graphs it loaded, and
// any under-replicated stateful units.
func clusterStatusLines(status *session.ClusterStatus) ([]string, error) {
	graphs := status.Graphs(nil)
	if graphs == nil {
		return nil, errors.New("a cluster status lacks the graphs of its node")
	}
	loaded := "none"
	if revision := graphs.LoadedRevision(); revision != nil {
		loaded = fmt.Sprintf("%d", *revision)
	}
	lines := []string{fmt.Sprintf("CLUSTER_STATUS node=%s loaded_revision=%s", status.Node(), loaded)}
	if refused := graphs.Refused(nil); refused != nil {
		revision := refused.Revision()
		if revision == nil {
			return nil, errors.New("refused graphs lack their revision")
		}
		lines = append(lines, fmt.Sprintf("REFUSED_GRAPHS revision=%d domain=%s reason=%s",
			*revision, refused.Domain(), text(refused.Reason())))
	}
	for index := 0; index < status.UnderReplicatedUnitsLength(); index++ {
		entry := new(session.UnderReplicatedUnit)
		if !status.UnderReplicatedUnits(entry, index) {
			return nil, errors.New("an under-replicated unit entry is missing")
		}
		entity, err := entityText(entry.Node(nil))
		if err != nil {
			return nil, err
		}
		placement, err := statePlacement(entry.UnitType(), entry.Unit)
		if err != nil {
			return nil, err
		}
		if entry.Replicas() >= entry.RequestedReplicas() {
			return nil, errors.New("an under-replicated unit must have replicas < requested_replicas")
		}
		lines = append(lines, fmt.Sprintf(
			"UNDER_REPLICATED domain=%s entity=%s placement=%s replicas=%d requested_replicas=%d",
			entry.Domain(), entity, placement, entry.Replicas(), entry.RequestedReplicas()))
	}
	return lines, nil
}

// dropReportLines renders what dropping entities discarded, by entity and kind.
func dropReportLines(report *session.DropReport) ([]string, error) {
	unreported := "none"
	if report.UnreportedLength() > 0 {
		nodes := make([]string, 0, report.UnreportedLength())
		for index := 0; index < report.UnreportedLength(); index++ {
			nodes = append(nodes, string(report.Unreported(index)))
		}
		unreported = strings.Join(nodes, ",")
	}
	lines := []string{"DROP unreported=" + unreported}
	for index := 0; index < report.EntitiesLength(); index++ {
		dropped := new(session.DroppedEntity)
		if !report.Entities(dropped, index) {
			return nil, errors.New("a dropped entity is missing")
		}
		entity, err := entityText(dropped.Entity(nil))
		if err != nil {
			return nil, err
		}
		lines = append(lines, "DROPPED entity="+entity)
		for work := 0; work < dropped.DiscardedLength(); work++ {
			discarded := new(session.DiscardedWork)
			if !dropped.Discarded(discarded, work) || discarded.Kind() == nil {
				return nil, errors.New("discarded work lacks its kind")
			}
			lines = append(lines, fmt.Sprintf("DISCARDED kind=%s items=%d",
				session.EnumNamesDiscardedWorkKind[*discarded.Kind()], discarded.Items()))
		}
	}
	return lines, nil
}

// stopEndingText renders how a stop ended and the request that enforced it.
func stopEndingText(report *session.StopReport) (string, error) {
	if report.EndingType() == session.StopEndingStopCompleted {
		return "completed", nil
	}
	if report.EndingType() != session.StopEndingStopEnforced {
		return "", fmt.Errorf("undeclared stop ending %d", report.EndingType())
	}
	enforced := new(session.StopEnforced)
	if err := union(report.Ending, enforced); err != nil {
		return "", err
	}
	switch enforced.ByType() {
	case session.StopRequestLicensingStopRequest:
		return "enforced by=licensing", nil
	case session.StopRequestOperatorStopRequest:
		operator := new(session.OperatorStopRequest)
		if err := union(enforced.By, operator); err != nil {
			return "", err
		}
		return "enforced by=operator:" + string(operator.ExecutionReference()), nil
	default:
		return "", fmt.Errorf("undeclared stop request %d", enforced.ByType())
	}
}

// stopReportLines renders how a stop ended and what each node's teardown cut.
func stopReportLines(report *session.StopReport) ([]string, error) {
	ending, err := stopEndingText(report)
	if err != nil {
		return nil, err
	}
	lines := []string{fmt.Sprintf("STOP domain=%s ending=%s", report.Domain(), ending)}
	for index := 0; index < report.NodesLength(); index++ {
		node := new(session.NodeStopReport)
		if !report.Nodes(node, index) {
			return nil, errors.New("a stop report lacks a node")
		}
		if node.CutsType() == session.NodeStopCutsUnreportedStopCuts {
			lines = append(lines, fmt.Sprintf("STOP_NODE name=%s cuts=unreported", node.Node()))
			continue
		}
		if node.CutsType() != session.NodeStopCutsReportedStopCuts {
			return nil, fmt.Errorf("undeclared stop cuts %d", node.CutsType())
		}
		reported := new(session.ReportedStopCuts)
		if err := union(node.Cuts, reported); err != nil {
			return nil, err
		}
		lines = append(lines, fmt.Sprintf("STOP_NODE name=%s cuts=%d", node.Node(), reported.CutsLength()))
		for position := 0; position < reported.CutsLength(); position++ {
			cut := new(session.StopCut)
			if !reported.Cuts(cut, position) || cut.Kind() == nil {
				return nil, errors.New("a stop cut lacks its kind")
			}
			entity, err := entityText(cut.Entity(nil))
			if err != nil {
				return nil, err
			}
			lines = append(lines, fmt.Sprintf("STOP_CUT entity=%s kind=%s items=%d",
				entity, session.EnumNamesStopCutKind[*cut.Kind()], cut.Items()))
		}
	}
	return lines, nil
}

// partitionChangeText renders how a statement's change of one partition ended.
func partitionChangeText(change *session.PartitionStateChange) (string, error) {
	switch change.OutcomeType() {
	case session.PartitionChangeOutcomePartitionChangeApplied:
		return "applied", nil
	case session.PartitionChangeOutcomePartitionChangeCancelled:
		cancelled := new(session.PartitionChangeCancelled)
		if err := union(change.Outcome, cancelled); err != nil {
			return "", err
		}
		if cancelled.Cause() == nil {
			return "", errors.New("a cancelled partition lacks its cause")
		}
		return "cancelled cause=" + session.EnumNamesStateChangeCancellation[*cancelled.Cause()], nil
	case session.PartitionChangeOutcomePartitionChangeFailed:
		failed := new(session.PartitionChangeFailed)
		if err := union(change.Outcome, failed); err != nil {
			return "", err
		}
		if failed.Failure() == nil {
			return "", errors.New("a failed partition lacks its reason")
		}
		return "failed failure=" + session.EnumNamesStateChangeFailure[*failed.Failure()], nil
	default:
		return "", fmt.Errorf("undeclared partition change outcome %d", change.OutcomeType())
	}
}

// stateChangeLines renders what a statement changed in a state table, by unit, and the branches it
// failed on.
func stateChangeLines(report *session.StateChangeReport) ([]string, error) {
	entity, err := entityText(report.Entity(nil))
	if err != nil {
		return nil, err
	}
	if report.Operation() == nil {
		return nil, errors.New("a state change lacks its operation")
	}
	lines := []string{fmt.Sprintf("STATE_CHANGE entity=%s table=%s operation=%s",
		entity, report.StateTable(), session.EnumNamesStateChangeOperation[*report.Operation()])}
	for index := 0; index < report.PartitionsLength(); index++ {
		change := new(session.PartitionStateChange)
		if !report.Partitions(change, index) {
			return nil, errors.New("a state change lacks a partition")
		}
		placement, err := statePlacement(change.UnitType(), change.Unit)
		if err != nil {
			return nil, err
		}
		outcome, err := partitionChangeText(change)
		if err != nil {
			return nil, err
		}
		lines = append(lines, fmt.Sprintf("STATE_CHANGE_UNIT placement=%s branches_examined=%d branches_changed=%d rows_changed=%d rows_in_flight=%d outcome=%s",
			placement, change.BranchesExamined(), change.BranchesChanged(), change.RowsChanged(), change.RowsInFlight(), outcome))
	}
	for index := 0; index < report.FailedBranchesLength(); index++ {
		failed := new(session.FailedBranchChange)
		if !report.FailedBranches(failed, index) || failed.Failure() == nil {
			return nil, errors.New("a failed branch lacks its reason")
		}
		placement, err := statePlacement(failed.UnitType(), failed.Unit)
		if err != nil {
			return nil, err
		}
		branch := "unparametrized"
		if fingerprint := failed.Branch(nil); fingerprint != nil {
			if branch, err = branchFingerprint(fingerprint); err != nil {
				return nil, err
			}
		}
		lines = append(lines, fmt.Sprintf("STATE_CHANGE_FAILED placement=%s branch=%s failure=%s",
			placement, branch, session.EnumNamesStateChangeFailure[*failed.Failure()]))
	}
	return append(lines, fmt.Sprintf("STATE_CHANGE_NOT_SHOWN branches=%d", report.FailedBranchesNotShown())), nil
}

// syncReplicasText renders how many replicas of each partition a SYNC asked for.
func syncReplicasText(kind session.SyncReplicas, read func(*flatbuffers.Table) bool) (string, error) {
	switch kind {
	case session.SyncReplicasCountedReplicas:
		counted := new(session.CountedReplicas)
		if err := union(read, counted); err != nil {
			return "", err
		}
		return fmt.Sprintf("replicas:%d", counted.Count()), nil
	case session.SyncReplicasAllReplicas:
		return "replicas:all", nil
	default:
		return "", fmt.Errorf("undeclared sync replicas %d", kind)
	}
}

// syncLevelText renders where a SYNC asked the state of every partition to be, and on what.
func syncLevelText(report *session.SyncReport) (string, error) {
	switch report.LevelType() {
	case session.SyncLevelSyncDurableToOwner:
		return "durable:owner", nil
	case session.SyncLevelSyncDurableToReplicas:
		level := new(session.SyncDurableToReplicas)
		if err := union(report.Level, level); err != nil {
			return "", err
		}
		replicas, err := syncReplicasText(level.ReplicasType(), level.Replicas)
		if err != nil {
			return "", err
		}
		return "durable:" + replicas, nil
	case session.SyncLevelSyncInMemoryToReplicas:
		level := new(session.SyncInMemoryToReplicas)
		if err := union(report.Level, level); err != nil {
			return "", err
		}
		replicas, err := syncReplicasText(level.ReplicasType(), level.Replicas)
		if err != nil {
			return "", err
		}
		return "memory:" + replicas, nil
	default:
		return "", fmt.Errorf("undeclared sync level %d", report.LevelType())
	}
}

// syncEndingText renders how a SYNC ended and what called it off.
func syncEndingText(report *session.SyncReport) (string, error) {
	switch report.EndingType() {
	case session.SyncEndingSyncReached:
		return "reached", nil
	case session.SyncEndingSyncFailed:
		return "failed", nil
	case session.SyncEndingSyncCancelled:
	default:
		return "", fmt.Errorf("undeclared sync ending %d", report.EndingType())
	}
	cancelled := new(session.SyncCancelled)
	if err := union(report.Ending, cancelled); err != nil {
		return "", err
	}
	switch cancelled.ByType() {
	case session.SyncCancellationSyncCancelRequested:
		return "cancelled by=request", nil
	case session.SyncCancellationSyncLimitPassed:
		limit := new(session.SyncLimitPassed)
		if err := union(cancelled.By, limit); err != nil {
			return "", err
		}
		return fmt.Sprintf("cancelled by=limit:%d", limit.AfterNanos()), nil
	case session.SyncCancellationSyncDomainStopped:
		return "cancelled by=stop", nil
	case session.SyncCancellationSyncLeadershipLost:
		return "cancelled by=leadership", nil
	default:
		return "", fmt.Errorf("undeclared sync cancellation %d", cancelled.ByType())
	}
}

// ownershipStatesText renders a non-empty set of states in the order the frame lists them.
func ownershipStatesText(length int, state func(int) session.OwnershipStateComponent) (string, error) {
	if length == 0 {
		return "", errors.New("a sync report names no state")
	}
	names := make([]string, 0, length)
	for index := 0; index < length; index++ {
		name, declared := session.EnumNamesOwnershipStateComponent[state(index)]
		if !declared {
			return "", fmt.Errorf("undeclared state %d", state(index))
		}
		names = append(names, name)
	}
	return strings.Join(names, ","), nil
}

// syncWaitText renders what an unfinished partition was still waiting for.
func syncWaitText(cancelled *session.PartitionCancelled) (string, error) {
	switch cancelled.WaitingForType() {
	case session.SyncWaitSyncWaitNoOwner:
		return "no-owner", nil
	case session.SyncWaitSyncWaitOwner:
		return "owner", nil
	case session.SyncWaitSyncWaitSave:
		save := new(session.SyncWaitSave)
		if err := union(cancelled.WaitingFor, save); err != nil {
			return "", err
		}
		states, err := ownershipStatesText(save.StatesLength(), save.States)
		return "save:" + states, err
	case session.SyncWaitSyncWaitCapacity:
		capacity := new(session.SyncWaitCapacity)
		if err := union(cancelled.WaitingFor, capacity); err != nil {
			return "", err
		}
		states, err := ownershipStatesText(capacity.StatesLength(), capacity.States)
		return "capacity:" + states, err
	case session.SyncWaitSyncWaitServers:
		servers := new(session.SyncWaitServers)
		if err := union(cancelled.WaitingFor, servers); err != nil {
			return "", err
		}
		return fmt.Sprintf("servers:%d", servers.Assigned()), nil
	case session.SyncWaitSyncWaitReplicas:
		replicas := new(session.SyncWaitReplicas)
		if err := union(cancelled.WaitingFor, replicas); err != nil {
			return "", err
		}
		if replicas.NodesLength() == 0 {
			return "", errors.New("a sync report names no server it waited for")
		}
		names := make([]string, 0, replicas.NodesLength())
		for index := 0; index < replicas.NodesLength(); index++ {
			names = append(names, string(replicas.Nodes(index)))
		}
		return "replicas:" + strings.Join(names, ","), nil
	default:
		return "", fmt.Errorf("undeclared sync wait %d", cancelled.WaitingForType())
	}
}

// partitionOutcomeText renders whether one partition reached the level, and why not.
func partitionOutcomeText(partition *session.PartitionSync) (string, error) {
	switch partition.OutcomeType() {
	case session.PartitionSyncOutcomePartitionReached:
		return "reached", nil
	case session.PartitionSyncOutcomePartitionFailed:
		failed := new(session.PartitionFailed)
		if err := union(partition.Outcome, failed); err != nil {
			return "", err
		}
		if failed.Reason() == nil {
			return "", errors.New("a failed partition lacks its reason")
		}
		return "failed reason=" + session.EnumNamesSyncFailure[*failed.Reason()], nil
	case session.PartitionSyncOutcomePartitionCancelled:
		cancelled := new(session.PartitionCancelled)
		if err := union(partition.Outcome, cancelled); err != nil {
			return "", err
		}
		wait, err := syncWaitText(cancelled)
		return "cancelled waiting_for=" + wait, err
	default:
		return "", fmt.Errorf("undeclared partition outcome %d", partition.OutcomeType())
	}
}

// syncReportLines renders how a SYNC ended, how far each partition came and what no save covers.
func syncReportLines(report *session.SyncReport) ([]string, error) {
	level, err := syncLevelText(report)
	if err != nil {
		return nil, err
	}
	ending, err := syncEndingText(report)
	if err != nil {
		return nil, err
	}
	lines := []string{fmt.Sprintf("SYNC domain=%s level=%s ending=%s", report.Domain(), level, ending)}
	for index := 0; index < report.PartitionsLength(); index++ {
		partition := new(session.PartitionSync)
		if !report.Partitions(partition, index) {
			return nil, errors.New("a sync report lacks a partition")
		}
		entity, err := entityText(partition.Entity(nil))
		if err != nil {
			return nil, err
		}
		unit, err := statePlacement(partition.UnitType(), partition.Unit)
		if err != nil {
			return nil, err
		}
		outcome, err := partitionOutcomeText(partition)
		if err != nil {
			return nil, err
		}
		lines = append(lines, fmt.Sprintf(
			"SYNC_PARTITION entity=%s unit=%s owner=%s confirmed=%d asked=%d outcome=%s",
			entity, unit, orNone(partition.Owner()), partition.Confirmed(), partition.Asked(), outcome))
	}
	for index := 0; index < report.UnsavedLength(); index++ {
		unsaved := new(session.UnsavedStates)
		if !report.Unsaved(unsaved, index) {
			return nil, errors.New("a sync report lacks a graph node with unsaved states")
		}
		entity, err := entityText(unsaved.Entity(nil))
		if err != nil {
			return nil, err
		}
		states, err := ownershipStatesText(unsaved.StatesLength(), unsaved.States)
		if err != nil {
			return nil, err
		}
		lines = append(lines, fmt.Sprintf("UNSAVED entity=%s states=%s", entity, states))
	}
	return lines, nil
}

// controlGroupText renders one control group as its hierarchy and its path.
func controlGroupText(group *session.ControlGroup) (string, error) {
	if group == nil || group.Hierarchy() == nil {
		return "", errors.New("a control group lacks its hierarchy")
	}
	return session.EnumNamesNodeControlGroupHierarchy[*group.Hierarchy()] + ":" + text(group.Path()), nil
}

// memoryRoomBoundText renders what bounds the room of a server.
func memoryRoomBoundText(room *session.MemoryRoom) (string, error) {
	switch room.BoundType() {
	case session.MemoryRoomBoundDataRoom:
		return "data", nil
	case session.MemoryRoomBoundAvailableRamRoom:
		return "available_ram", nil
	case session.MemoryRoomBoundControlGroupRoom:
		bound := new(session.ControlGroupRoom)
		if err := union(room.Bound, bound); err != nil {
			return "", err
		}
		return controlGroupText(bound.Group(nil))
	default:
		return "", fmt.Errorf("undeclared bound of a memory room %d", room.BoundType())
	}
}

// memoryFigureText renders a figure that a server could not read.
func memoryFigureText(missing *session.MissingMemoryFigure) (string, error) {
	switch missing.FigureType() {
	case session.MemoryFigureAvailableRamFigure:
		return "available_ram", nil
	case session.MemoryFigureControlGroupsFigure:
		return "control_groups", nil
	case session.MemoryFigureControlGroupFigure:
		figure := new(session.ControlGroupFigure)
		if err := union(missing.Figure, figure); err != nil {
			return "", err
		}
		if figure.Kind() == nil {
			return "", errors.New("a control group figure lacks its kind")
		}
		group, err := controlGroupText(figure.Group(nil))
		if err != nil {
			return "", err
		}
		return session.EnumNamesControlGroupFigureKind[*figure.Kind()] + ":" + group, nil
	default:
		return "", fmt.Errorf("undeclared memory figure %d", missing.FigureType())
	}
}

// plannedMemoryText renders a figure of a plan: its bytes, and whether more can be needed.
func plannedMemoryText(planned *session.PlannedMemory) (string, error) {
	if planned == nil {
		return "", errors.New("a planned figure is missing")
	}
	return fmt.Sprintf("planned=%d at_least=%t", planned.KnownBytes(), planned.AtLeast()), nil
}

// memoryShortfallLines renders a server that lacks room, and what a change adds to it.
func memoryShortfallLines(shortfall *session.ServerShortfall) ([]string, error) {
	room := shortfall.Room(nil)
	if room == nil {
		return nil, errors.New("a shortfall lacks the room of its server")
	}
	bound, err := memoryRoomBoundText(room)
	if err != nil {
		return nil, err
	}
	lines := []string{fmt.Sprintf("MEMORY_SHORT server=%s room=%d bound=%s", shortfall.Server(), room.Bytes(), bound)}
	for index := 0; index < room.MissingLength(); index++ {
		missing := new(session.MissingMemoryFigure)
		if !room.Missing(missing, index) || missing.Reason() == nil {
			return nil, errors.New("a missing memory figure lacks its reason")
		}
		figure, err := memoryFigureText(missing)
		if err != nil {
			return nil, err
		}
		lines = append(lines, fmt.Sprintf("MEMORY_ROOM_MISSING figure=%s reason=%s",
			figure, session.EnumNamesNodeUnmeasuredReason[*missing.Reason()]))
	}
	for index := 0; index < shortfall.NodesLength(); index++ {
		node := new(session.NodeShortfall)
		if !shortfall.Nodes(node, index) || node.Basis() == nil {
			return nil, errors.New("a graph node of a shortfall lacks its basis")
		}
		entity, err := entityText(node.Node(nil))
		if err != nil {
			return nil, err
		}
		planned, err := plannedMemoryText(node.Planned(nil))
		if err != nil {
			return nil, err
		}
		lines = append(lines, fmt.Sprintf("MEMORY_SHORT_NODE entity=%s units=%d %s basis=%s elsewhere=%s",
			entity, node.Units(), planned, session.EnumNamesPlanBasis[*node.Basis()], orNone(node.Elsewhere())))
	}
	return lines, nil
}

// memoryWarningLines renders what a change is planned to need that its servers lack, and what is not
// known yet.
func memoryWarningLines(warnings *session.MemoryWarnings) ([]string, error) {
	var lines []string
	for index := 0; index < warnings.ShortfallsLength(); index++ {
		shortfall := new(session.ServerShortfall)
		if !warnings.Shortfalls(shortfall, index) {
			return nil, errors.New("a shortfall is missing")
		}
		short, err := memoryShortfallLines(shortfall)
		if err != nil {
			return nil, err
		}
		lines = append(lines, short...)
	}
	for index := 0; index < warnings.AwaitingLength(); index++ {
		awaiting := new(session.AwaitingMemory)
		if !warnings.Awaiting(awaiting, index) || awaiting.Basis() == nil {
			return nil, errors.New("a graph node that awaits its partitions lacks its basis")
		}
		entity, err := entityText(awaiting.Node(nil))
		if err != nil {
			return nil, err
		}
		planned, err := plannedMemoryText(awaiting.Planned(nil))
		if err != nil {
			return nil, err
		}
		lines = append(lines, fmt.Sprintf("MEMORY_AWAITING entity=%s %s basis=%s",
			entity, planned, session.EnumNamesPlanBasis[*awaiting.Basis()]))
	}
	for index := 0; index < warnings.CrowdedLength(); index++ {
		crowded := new(session.CrowdedParametrizer)
		if !warnings.Crowded(crowded, index) {
			return nil, errors.New("a crowded parametrizer is missing")
		}
		lines = append(lines, crowdedParametrizerLine(crowded))
	}
	return lines, nil
}

func crowdedParametrizerLine(crowded *session.CrowdedParametrizer) string {
	return fmt.Sprintf("MEMORY_CROWDED parametrizer=%s partitions=%d max_branches=%d",
		crowded.Parametrizer(), crowded.Partitions(), crowded.MaxBranches())
}

// uploadLines renders one frame of a resource upload stream.
func uploadLines(frame []byte) ([]string, error) {
	if err := frameRoot(frame, "NXUM"); err != nil {
		return nil, err
	}
	message := session.GetRootAsUploadMessage(frame, 0)
	switch message.PartType() {
	case session.UploadPartUploadStart:
		start := new(session.UploadStart)
		if err := union(message.Part, start); err != nil {
			return nil, err
		}
		return []string{fmt.Sprintf("UPLOAD_START request=%d domain=%s resource=%s identity=%s total_bytes=%d",
			start.RequestId(), start.Domain(), start.Resource(), start.UploadIdentity(), start.TotalBytes())}, nil
	case session.UploadPartUploadChunk:
		chunk := new(session.UploadChunk)
		if err := union(message.Part, chunk); err != nil {
			return nil, err
		}
		return []string{"UPLOAD_CHUNK bytes=" + hex.EncodeToString(chunk.BytesBytes())}, nil
	}
	return nil, fmt.Errorf("undeclared upload part %d", message.PartType())
}

// uploadReplyLines renders the typed outcome and all diagnostics of a resource upload.
func uploadReplyLines(frame []byte) ([]string, error) {
	if err := frameRoot(frame, "NXUR"); err != nil {
		return nil, err
	}
	reply := session.GetRootAsUploadReply(frame, 0)
	request := "none"
	if id := reply.RequestId(); id != nil {
		request = fmt.Sprintf("%d", *id)
	}
	prefix := "UPLOAD_REPLY " + request
	var line string
	switch reply.DispositionType() {
	case session.UploadDispositionResourceInstalled:
		installed := new(session.ResourceInstalled)
		if err := union(reply.Disposition, installed); err != nil {
			return nil, err
		}
		origin := installed.Origin()
		if origin == nil {
			return nil, errors.New("an installed upload has no origin")
		}
		line = fmt.Sprintf("%s INSTALLED identity=%s version=%d origin=%s", prefix,
			installed.UploadIdentity(), installed.Version(), session.EnumNamesOutcomeOrigin[*origin])
	case session.UploadDispositionUploadFailed:
		failed := new(session.UploadFailed)
		if err := union(reply.Disposition, failed); err != nil {
			return nil, err
		}
		failure := failed.Failure()
		if failure == nil {
			return nil, errors.New("a refused upload has no reason")
		}
		version := "none"
		if assigned := failed.AssignedVersion(); assigned != nil {
			version = fmt.Sprintf("%d", *assigned)
		}
		line = fmt.Sprintf("%s FAILED identity=%s failure=%s version=%s", prefix,
			orNone(failed.UploadIdentity()), session.EnumNamesUploadFailure[*failure], version)
	case session.UploadDispositionLeaderRedirect:
		redirect := new(session.LeaderRedirect)
		if err := union(reply.Disposition, redirect); err != nil {
			return nil, err
		}
		line = prefix + " NOT_LEADER leader=none"
		if leader := redirect.Leader(nil); leader != nil {
			line = fmt.Sprintf("%s NOT_LEADER leader=%s grpc=%s console=%s", prefix,
				leader.Node(), orNone(leader.GrpcUri()), orNone(leader.WebConsoleUri()))
		}
	default:
		return nil, fmt.Errorf("undeclared upload disposition %d", reply.DispositionType())
	}
	lines := []string{line + " message=" + text(reply.Message())}
	for index := 0; index < reply.DiagnosticsLength(); index++ {
		diagnostic := new(session.Diagnostic)
		reply.Diagnostics(diagnostic, index)
		span := "none"
		if location := diagnostic.Span(nil); location != nil {
			span = fmt.Sprintf("%d..%d", location.Start(), location.End())
		}
		lines = append(lines, fmt.Sprintf("DIAGNOSTIC span=%s message=%s", span, text(diagnostic.Message())))
	}
	return lines, nil
}

// restoreLines renders one frame of a restore stream.
func restoreLines(frame []byte) ([]string, error) {
	if err := frameRoot(frame, "NXRM"); err != nil {
		return nil, err
	}
	message := session.GetRootAsRestoreMessage(frame, 0)
	switch message.PartType() {
	case session.RestorePartRestoreStart:
		start := new(session.RestoreStart)
		if err := union(message.Part, start); err != nil {
			return nil, err
		}
		digest := start.Digest(nil)
		if start.RequestId() == 0 || start.TotalBytes() == 0 || digest == nil || digest.BytesLength() != 32 {
			return nil, errors.New("a restore start lacks its request, size or digest")
		}
		return []string{fmt.Sprintf(
			"RESTORE_START request=%d reference=%s statement=%s total_bytes=%d digest=%s",
			start.RequestId(), start.ExecutionReference(), text(start.Statement()), start.TotalBytes(),
			hex.EncodeToString(digest.BytesBytes()))}, nil
	case session.RestorePartRestoreChunk:
		chunk := new(session.RestoreChunk)
		if err := union(message.Part, chunk); err != nil {
			return nil, err
		}
		if chunk.BytesLength() == 0 {
			return nil, errors.New("a restore chunk is empty")
		}
		return []string{"RESTORE_CHUNK bytes=" + hex.EncodeToString(chunk.BytesBytes())}, nil
	}
	return nil, fmt.Errorf("undeclared restore part %d", message.PartType())
}

// restoreReplyLines renders the frame that answers a restore stream.
func restoreReplyLines(frame []byte) ([]string, error) {
	if err := frameRoot(frame, "NXRR"); err != nil {
		return nil, err
	}
	reply := session.GetRootAsRestoreReply(frame, 0)
	request := "none"
	if id := reply.RequestId(); id != nil {
		request = fmt.Sprintf("%d", *id)
	}
	switch reply.DispositionType() {
	case session.RestoreDispositionCommandOutcome:
		outcome := new(session.CommandOutcome)
		if err := union(reply.Disposition, outcome); err != nil {
			return nil, err
		}
		return commandLines("RESTORE_REPLY "+request+" COMMAND", outcome)
	case session.RestoreDispositionRestoreUploadFailed:
		failed := new(session.RestoreUploadFailed)
		if err := union(reply.Disposition, failed); err != nil {
			return nil, err
		}
		failure := failed.Failure()
		if failure == nil {
			return nil, errors.New("a restore refusal has no reason")
		}
		return []string{fmt.Sprintf("RESTORE_REPLY %s FAILED failure=%s message=%s", request,
			session.EnumNamesRestoreUploadFailure[*failure], text(failed.Message()))}, nil
	}
	return nil, fmt.Errorf("undeclared restore disposition %d", reply.DispositionType())
}

// backupLines renders the archive a completed backup reports.
func backupLines(archive *session.BackupArchiveSummary) ([]string, error) {
	digest := archive.Digest(nil)
	resources := archive.Resources()
	if archive.TotalBytes() == 0 || digest == nil || digest.BytesLength() != 32 || resources == nil {
		return nil, errors.New("a backup archive lacks its size, digest or resources")
	}
	users := "none"
	if count := archive.Users(); count != nil {
		users = fmt.Sprintf("%d", *count)
	}
	lines := []string{fmt.Sprintf(
		"BACKUP total_bytes=%d digest=%s captured_at=%d retained_until=%d resources=%s users=%s",
		archive.TotalBytes(), hex.EncodeToString(digest.BytesBytes()), archive.CapturedAt(),
		archive.RetainedUntil(), session.EnumNamesBackupResources[*resources], users)}
	for index := 0; index < archive.DomainsLength(); index++ {
		domain := new(session.BackupDomainSummary)
		if !archive.Domains(domain, index) {
			return nil, errors.New("a backup domain is missing")
		}
		lines = append(lines, fmt.Sprintf(
			"BACKUP_DOMAIN domain=%s revision=%d sections=%d section_bytes=%d",
			domain.Domain(), domain.Revision(), domain.Sections(), domain.SectionBytes()))
	}
	return lines, nil
}

// submissionLine renders the terminal outcome of one submitted batch.
func submissionLine(id uint64, outcome *session.SubmissionOutcome) (string, error) {
	message := text(outcome.Message())
	switch outcome.DispositionType() {
	case session.SubmissionDispositionSubmissionCompleted:
		return fmt.Sprintf("REPLY %d SUBMISSION completed message=%s", id, message), nil
	case session.SubmissionDispositionSubmissionNotAdmitted:
		notAdmitted := new(session.SubmissionNotAdmitted)
		if err := union(outcome.Disposition, notAdmitted); err != nil {
			return "", err
		}
		refusal := notAdmitted.Refusal()
		if refusal == nil {
			return "", errors.New("a refused submission has no refusal")
		}
		return fmt.Sprintf("REPLY %d SUBMISSION not_admitted refusal=%s message=%s", id,
			session.EnumNamesSubmissionRefusal[*refusal], message), nil
	case session.SubmissionDispositionSubmissionOutcomeUnknown:
		unknown := new(session.SubmissionOutcomeUnknown)
		if err := union(outcome.Disposition, unknown); err != nil {
			return "", err
		}
		cause := unknown.Cause()
		if cause == nil {
			return "", errors.New("an unknown submission outcome has no cause")
		}
		return fmt.Sprintf("REPLY %d SUBMISSION unknown cause=%s message=%s", id,
			session.EnumNamesOutcomeUncertainty[*cause], message), nil
	}
	return "", fmt.Errorf("undeclared submission disposition %d", outcome.DispositionType())
}

func submissionRowsLines(id uint64, part *session.SubmissionRowsPart) ([]string, error) {
	if part.TotalResults() == 0 || part.TotalResults() > part.RowCount() ||
		part.IncompleteLength() == 0 ||
		uint64(part.Offset())+uint64(part.IncompleteLength()) > uint64(part.TotalResults()) {
		return nil, errors.New("invalid submission row part counts")
	}
	lines := []string{fmt.Sprintf("REPLY %d SUBMISSION_ROWS rows=%d total=%d offset=%d",
		id, part.RowCount(), part.TotalResults(), part.Offset())}
	var previous uint32
	for i := 0; i < part.IncompleteLength(); i++ {
		entry := new(session.SubmissionRowOutcome)
		if !part.Incomplete(entry, i) || entry.Result() == nil || entry.Row() >= part.RowCount() ||
			(i > 0 && entry.Row() <= previous) {
			return nil, errors.New("invalid submission row entry")
		}
		previous = entry.Row()
		var cause string
		var retryAfter *int64
		switch *entry.Result() {
		case session.SubmissionRowResultAckTimedOut:
			if entry.RetryAfterNanos() != nil {
				return nil, errors.New("a non-throttled row carries retry_after_nanos")
			}
			cause = "ack_timed_out"
		case session.SubmissionRowResultRejected:
			if entry.RetryAfterNanos() != nil {
				return nil, errors.New("a non-throttled row carries retry_after_nanos")
			}
			cause = "rejected"
		case session.SubmissionRowResultInterrupted:
			if len(entry.Message()) != 0 || entry.RetryAfterNanos() != nil {
				return nil, errors.New("an interrupted row carries a message or retry_after_nanos")
			}
			cause = "interrupted"
		case session.SubmissionRowResultThrottled:
			if len(entry.Message()) != 0 || entry.RetryAfterNanos() == nil || *entry.RetryAfterNanos() < 0 {
				return nil, errors.New("a throttled row requires empty message and non-negative retry_after_nanos")
			}
			cause = "throttled"
			retryAfter = entry.RetryAfterNanos()
		case session.SubmissionRowResultNotTaken:
			if len(entry.Message()) != 0 || entry.RetryAfterNanos() != nil {
				return nil, errors.New("a not_taken row carries a message or retry_after_nanos")
			}
			cause = "not_taken"
		default:
			return nil, fmt.Errorf("undeclared submission row result %d", *entry.Result())
		}
		if len(entry.Message()) > 256 {
			return nil, errors.New("submission row message exceeds its bound")
		}
		if retryAfter != nil {
			lines = append(lines, fmt.Sprintf("ROW %d %s retry_after_nanos=%d message=%s", entry.Row(), cause, *retryAfter, text(entry.Message())))
		} else {
			lines = append(lines, fmt.Sprintf("ROW %d %s message=%s", entry.Row(), cause, text(entry.Message())))
		}
	}
	return lines, nil
}

// downloadRequestLines renders the request of a backup download.
func downloadRequestLines(frame []byte) ([]string, error) {
	if err := frameRoot(frame, "NXBQ"); err != nil {
		return nil, err
	}
	request := session.GetRootAsBackupDownloadRequest(frame, 0)
	return []string{"REQUEST DOWNLOAD_BACKUP reference=" + string(request.ExecutionReference())}, nil
}

// downloadLines renders one frame of a backup download stream.
func downloadLines(frame []byte) ([]string, error) {
	if err := frameRoot(frame, "NXBD"); err != nil {
		return nil, err
	}
	message := session.GetRootAsBackupDownloadMessage(frame, 0)
	switch message.PartType() {
	case session.BackupDownloadPartBackupArchiveStart:
		start := new(session.BackupArchiveStart)
		if err := union(message.Part, start); err != nil {
			return nil, err
		}
		digest := start.Digest(nil)
		if start.TotalBytes() == 0 || digest == nil || digest.BytesLength() != 32 {
			return nil, errors.New("a download start lacks its size or digest")
		}
		return []string{fmt.Sprintf("DOWNLOAD START total_bytes=%d digest=%s", start.TotalBytes(),
			hex.EncodeToString(digest.BytesBytes()))}, nil
	case session.BackupDownloadPartBackupArchiveChunk:
		chunk := new(session.BackupArchiveChunk)
		if err := union(message.Part, chunk); err != nil {
			return nil, err
		}
		if chunk.BytesLength() == 0 {
			return nil, errors.New("a download chunk is empty")
		}
		return []string{"DOWNLOAD CHUNK bytes=" + hex.EncodeToString(chunk.BytesBytes())}, nil
	case session.BackupDownloadPartBackupArchiveComplete:
		return []string{"DOWNLOAD COMPLETE"}, nil
	case session.BackupDownloadPartBackupDownloadFailed:
		failed := new(session.BackupDownloadFailed)
		if err := union(message.Part, failed); err != nil {
			return nil, err
		}
		failure := failed.Failure()
		if failure == nil {
			return nil, errors.New("a download refusal has no reason")
		}
		return []string{fmt.Sprintf("DOWNLOAD FAILED failure=%s message=%s",
			session.EnumNamesBackupDownloadFailure[*failure], text(failed.Message()))}, nil
	case session.BackupDownloadPartLeaderRedirect:
		redirect := new(session.LeaderRedirect)
		if err := union(message.Part, redirect); err != nil {
			return nil, err
		}
		if leader := redirect.Leader(nil); leader != nil {
			return []string{fmt.Sprintf("DOWNLOAD LEADER node=%s grpc=%s console=%s", leader.Node(),
				orNone(leader.GrpcUri()), orNone(leader.WebConsoleUri()))}, nil
		}
		return []string{"DOWNLOAD LEADER none"}, nil
	case session.BackupDownloadPartBackupArchiveHolder:
		answer := new(session.BackupArchiveHolder)
		if err := union(message.Part, answer); err != nil {
			return nil, err
		}
		holder := answer.Holder(nil)
		if holder == nil {
			return nil, errors.New("a holder answer names no node")
		}
		return []string{fmt.Sprintf("DOWNLOAD HOLDER node=%s grpc=%s console=%s", holder.Node(),
			orNone(holder.GrpcUri()), orNone(holder.WebConsoleUri()))}, nil
	}
	return nil, fmt.Errorf("undeclared download part %d", message.PartType())
}

func serverLines(frame []byte, fields, keys []field) ([]string, error) {
	if err := frameRoot(frame, "NXEL"); err != nil {
		return nil, err
	}
	message := session.GetRootAsServerMessage(frame, 0)
	switch message.BodyType() {
	case session.ServerBodySessionOpened:
		value := new(session.SessionOpened)
		if err := union(message.Body, value); err != nil {
			return nil, err
		}
		validity := "absent"
		if nanos := value.CommandRetryValidityNanos(); nanos != nil {
			validity = fmt.Sprintf("%d", *nanos)
		}
		revision := value.CredentialRevision()
		if revision == nil {
			return nil, errors.New("a session opening has no credential revision")
		}
		return []string{fmt.Sprintf("EVENT SESSION_OPENED frame=%d transfer=%d depth=%d entries=%d string=%d credential_revision=%d snapshot_interval_nanos=%d command_retry_validity_nanos=%s web_console_request_timeout_nanos=%d web_console_connect_timeout_nanos=%d web_console_retry_backoff_nanos=%d web_console_retry_max_backoff_nanos=%d web_console_restoration_backoff_nanos=%d web_console_restore_frame_capacity=%d", *value.FrameBytes(), *value.TransferBytes(), *value.NestingDepth(), *value.CollectionEntries(), *value.StringBytes(), *revision, *value.SnapshotIntervalNanos(), validity, *value.WebConsoleRequestTimeoutNanos(), *value.WebConsoleConnectTimeoutNanos(), *value.WebConsoleRetryBackoffNanos(), *value.WebConsoleRetryMaxBackoffNanos(), *value.WebConsoleRestorationBackoffNanos(), *value.WebConsoleRestoreFrameCapacity())}, nil
	case session.ServerBodySessionEnding:
		ending := new(session.SessionEnding)
		if err := union(message.Body, ending); err != nil {
			return nil, err
		}
		if ending.ReasonType() != session.SessionEndReasonAuthenticationRevoked {
			return nil, errors.New("the corpus session must end with revoked authentication")
		}
		if err := union(ending.Reason, new(session.AuthenticationRevoked)); err != nil {
			return nil, err
		}
		return []string{"EVENT SESSION_ENDING reason=AuthenticationRevoked"}, nil
	case session.ServerBodyReply:
		value := new(session.Reply)
		if err := union(message.Body, value); err != nil {
			return nil, err
		}
		id := value.RequestId()
		switch value.BodyType() {
		case session.ReplyBodyCommandOutcome:
			outcome := new(session.CommandOutcome)
			if err := union(value.Body, outcome); err != nil {
				return nil, err
			}
			return commandLines(fmt.Sprintf("REPLY %d COMMAND", id), outcome)
		case session.ReplyBodyWasmStateRecord:
			record := new(session.WasmStateRecord)
			if err := union(value.Body, record); err != nil {
				return nil, err
			}
			return wasmStateRecordLines(id, record)
		case session.ReplyBodyDescribeRecord:
			record := new(session.DescribeRecord)
			if err := union(value.Body, record); err != nil {
				return nil, err
			}
			return describeRecordLines(id, record)
		case session.ReplyBodyRequestRejected:
			rejected := new(session.RequestRejected)
			if err := union(value.Body, rejected); err != nil {
				return nil, err
			}
			rejection := rejected.Rejection()
			if rejection == nil {
				return nil, errors.New("a rejection has no reason")
			}
			return []string{fmt.Sprintf("REPLY %d REJECTED %s field=%s message=%s", id,
				session.EnumNamesRequestRejection[*rejection], orNone(rejected.Field()),
				text(rejected.Message()))}, nil
		case session.ReplyBodySubscribeOutcome:
			outcome := new(session.SubscribeOutcome)
			if err := union(value.Body, outcome); err != nil {
				return nil, err
			}
			if outcome.DispositionType() == session.SubscribeDispositionSubscriptionRefused {
				refused := new(session.SubscriptionRefused)
				if err := union(outcome.Disposition, refused); err != nil {
					return nil, err
				}
				refusal := refused.Refusal()
				if refusal == nil {
					return nil, errors.New("a subscription refusal has no reason")
				}
				recovery := refused.Recovery()
				if recovery == nil {
					return nil, errors.New("a subscription refusal has no recovery")
				}
				lines := []string{fmt.Sprintf("REPLY %d SUBSCRIBE_REFUSED refusal=%s recovery=%s message=%s", id,
					session.EnumNamesSubscriptionRefusal[*refusal], session.EnumNamesRefusalRecovery[*recovery],
					text(outcome.Message()))}
				for index := 0; index < outcome.DiagnosticsLength(); index++ {
					diagnostic := new(session.Diagnostic)
					outcome.Diagnostics(diagnostic, index)
					lines = append(lines, diagnosticLine(diagnostic))
				}
				return lines, nil
			}
			opened, _, _, lines, err := schemaLines(frame)
			if err != nil {
				return nil, err
			}
			handle := opened.Subscription(nil)
			kind := opened.SubscriptionType()
			if handle == nil || kind == nil {
				return nil, errors.New("an opened subscription lacks its handle or type")
			}
			head := fmt.Sprintf("REPLY %d SUBSCRIBED name=%s generation=%d domain=%s relay=%s type=%s", id,
				handle.Name(), handle.Generation(), opened.Domain(), opened.Relay(),
				session.EnumNamesSubscriptionType[*kind])
			return append([]string{head}, lines...), nil
		case session.ReplyBodySuggestOutcome:
			outcome := new(session.SuggestOutcome)
			if err := union(value.Body, outcome); err != nil {
				return nil, err
			}
			status := outcome.Status()
			if status == nil {
				return nil, errors.New("a suggestion reply has no status")
			}
			lines := []string{fmt.Sprintf("REPLY %d SUGGEST status=%s continuation=%s", id,
				session.EnumNamesSuggestionStatus[*status], orNone(outcome.Continuation()))}
			for index := 0; index < outcome.SuggestionsLength(); index++ {
				suggestion := new(session.Suggestion)
				if !outcome.Suggestions(suggestion, index) {
					return nil, errors.New("a suggestion is missing")
				}
				kind := suggestion.Kind()
				edit := suggestion.Edit(nil)
				if kind == nil || edit == nil {
					return nil, errors.New("a suggestion has no kind or edit")
				}
				lines = append(lines, fmt.Sprintf(
					"SUGGESTION kind=%s value=%s edit=%d..%d replacement=%s",
					session.EnumNamesSuggestionKind[*kind], text(suggestion.Value()),
					edit.Start(), edit.End(), text(edit.Replacement())))
			}
			return lines, nil
		case session.ReplyBodyChoiceOutcome:
			outcome := new(session.ChoiceOutcome)
			if err := union(value.Body, outcome); err != nil {
				return nil, err
			}
			status := outcome.Status()
			if status == nil {
				return nil, errors.New("a choice reply has no status")
			}
			lines := []string{fmt.Sprintf("REPLY %d CHOICE status=%s cursor=%s", id,
				session.EnumNamesChoiceStatus[*status], orNone(outcome.PageCursor()))}
			for index := 0; index < outcome.ChoicesLength(); index++ {
				choice := new(session.Choice)
				if !outcome.Choices(choice, index) {
					return nil, errors.New("a choice is missing")
				}
				var selected tableOf
				if err := union(choice.Value, &selected); err != nil {
					return nil, err
				}
				typed, err := choiceValue(choice.ValueType(), selected)
				if err != nil {
					return nil, err
				}
				presentation := choice.Presentation(nil)
				if presentation == nil {
					return nil, errors.New("a choice has no presentation")
				}
				lines = append(lines, fmt.Sprintf("CHOICE value=%s label=%s detail=%s group=%s",
					typed, text(presentation.Label()), optionalText(presentation.Detail()),
					optionalText(presentation.Group())))
			}
			return lines, nil
		case session.ReplyBodyDomainClockAttachOutcome:
			outcome := new(session.DomainClockAttachOutcome)
			if err := union(value.Body, outcome); err != nil {
				return nil, err
			}
			message := text(outcome.Message())
			switch outcome.DispositionType() {
			case session.DomainClockAttachDispositionDomainClockAttached:
				attached := new(session.DomainClockAttached)
				if err := union(outcome.Disposition, attached); err != nil {
					return nil, err
				}
				clock := attached.Clock(nil)
				if clock == nil {
					return nil, errors.New("an attached clock is missing")
				}
				line, err := clockLine(clock)
				if err != nil {
					return nil, err
				}
				return []string{fmt.Sprintf("REPLY %d DOMAIN_CLOCK_ATTACH attached domain=%s message=%s",
					id, attached.Domain(), message), line}, nil
			case session.DomainClockAttachDispositionDomainClockAlreadyAttached:
				already := new(session.DomainClockAlreadyAttached)
				if err := union(outcome.Disposition, already); err != nil {
					return nil, err
				}
				return []string{fmt.Sprintf("REPLY %d DOMAIN_CLOCK_ATTACH already_attached domain=%s message=%s",
					id, already.Domain(), message)}, nil
			case session.DomainClockAttachDispositionDomainNotFound:
				notFound := new(session.DomainNotFound)
				if err := union(outcome.Disposition, notFound); err != nil {
					return nil, err
				}
				return []string{fmt.Sprintf("REPLY %d DOMAIN_CLOCK_ATTACH domain_not_found domain=%s message=%s",
					id, notFound.Domain(), message)}, nil
			case session.DomainClockAttachDispositionDomainClockAttachRefused:
				refused := new(session.DomainClockAttachRefused)
				if err := union(outcome.Disposition, refused); err != nil {
					return nil, err
				}
				refusal := refused.Refusal()
				if refusal == nil {
					return nil, errors.New("a clock attach refusal has no reason")
				}
				return []string{fmt.Sprintf("REPLY %d DOMAIN_CLOCK_ATTACH refused refusal=%s message=%s", id,
					session.EnumNamesDomainClockAttachRefusal[*refusal], message)}, nil
			}
			return nil, fmt.Errorf("undeclared attach disposition %d", outcome.DispositionType())
		case session.ReplyBodyDomainClockDetachOutcome:
			outcome := new(session.DomainClockDetachOutcome)
			if err := union(value.Body, outcome); err != nil {
				return nil, err
			}
			message := text(outcome.Message())
			switch outcome.DispositionType() {
			case session.DomainClockDetachDispositionDomainClockDetached:
				detached := new(session.DomainClockDetached)
				if err := union(outcome.Disposition, detached); err != nil {
					return nil, err
				}
				return []string{fmt.Sprintf("REPLY %d DOMAIN_CLOCK_DETACH detached domain=%s message=%s",
					id, detached.Domain(), message)}, nil
			case session.DomainClockDetachDispositionDomainClockNotAttached:
				notAttached := new(session.DomainClockNotAttached)
				if err := union(outcome.Disposition, notAttached); err != nil {
					return nil, err
				}
				return []string{fmt.Sprintf("REPLY %d DOMAIN_CLOCK_DETACH not_attached domain=%s message=%s",
					id, notAttached.Domain(), message)}, nil
			}
			return nil, fmt.Errorf("the corpus holds no %d detach disposition", outcome.DispositionType())
		case session.ReplyBodyOpenIngestorOutcome:
			outcome := new(session.OpenIngestorOutcome)
			if err := union(value.Body, outcome); err != nil {
				return nil, err
			}
			switch outcome.DispositionType() {
			case session.OpenIngestorDispositionProducerOpened:
				opened := new(session.ProducerOpened)
				if err := union(outcome.Disposition, opened); err != nil {
					return nil, err
				}
				return producerLines(id, opened, outcome.Message())
			case session.OpenIngestorDispositionProducerRefused:
				refused := new(session.ProducerRefused)
				if err := union(outcome.Disposition, refused); err != nil {
					return nil, err
				}
				refusal := refused.Refusal()
				if refusal == nil {
					return nil, errors.New("a refused producer has no refusal")
				}
				recovery := refused.Recovery()
				if recovery == nil {
					return nil, errors.New("a refused producer has no recovery")
				}
				return []string{fmt.Sprintf("REPLY %d INGESTOR_REFUSED refusal=%s recovery=%s message=%s", id,
					session.EnumNamesProducerRefusal[*refusal], session.EnumNamesRefusalRecovery[*recovery],
					text(outcome.Message()))}, nil
			}
			return nil, fmt.Errorf("undeclared open disposition %d", outcome.DispositionType())
		case session.ReplyBodyProducerCreditOutcome:
			outcome := new(session.ProducerCreditOutcome)
			if err := union(value.Body, outcome); err != nil {
				return nil, err
			}
			switch outcome.DispositionType() {
			case session.ProducerCreditDispositionProducerCreditGranted:
				return []string{fmt.Sprintf("REPLY %d PRODUCER_CREDIT granted message=%s", id,
					text(outcome.Message()))}, nil
			case session.ProducerCreditDispositionProducerCreditNotGranted:
				notGranted := new(session.ProducerCreditNotGranted)
				if err := union(outcome.Disposition, notGranted); err != nil {
					return nil, err
				}
				refusal := notGranted.Refusal()
				if refusal == nil {
					return nil, errors.New("a credit not granted has no refusal")
				}
				return []string{fmt.Sprintf("REPLY %d PRODUCER_CREDIT not_granted refusal=%s message=%s", id,
					session.EnumNamesProducerCreditRefusal[*refusal], text(outcome.Message()))}, nil
			}
			return nil, fmt.Errorf("undeclared credit disposition %d", outcome.DispositionType())
		case session.ReplyBodySubmissionOutcome:
			outcome := new(session.SubmissionOutcome)
			if err := union(value.Body, outcome); err != nil {
				return nil, err
			}
			line, err := submissionLine(id, outcome)
			if err != nil {
				return nil, err
			}
			return []string{line}, nil
		case session.ReplyBodySubmissionRowsPart:
			part := new(session.SubmissionRowsPart)
			if err := union(value.Body, part); err != nil {
				return nil, err
			}
			return submissionRowsLines(id, part)
		case session.ReplyBodyCloseIngestorOutcome:
			outcome := new(session.CloseIngestorOutcome)
			if err := union(value.Body, outcome); err != nil {
				return nil, err
			}
			disposition := ""
			switch outcome.DispositionType() {
			case session.CloseIngestorDispositionProducerClosed:
				disposition = "closed"
			case session.CloseIngestorDispositionProducerNotOpen:
				disposition = "not_open"
			default:
				return nil, fmt.Errorf("undeclared close disposition %d", outcome.DispositionType())
			}
			return []string{fmt.Sprintf("REPLY %d INGESTOR_CLOSE %s message=%s", id, disposition,
				text(outcome.Message()))}, nil
		case session.ReplyBodyOpenEmitterOutcome:
			outcome := new(session.OpenEmitterOutcome)
			if err := union(value.Body, outcome); err != nil {
				return nil, err
			}
			switch outcome.DispositionType() {
			case session.OpenEmitterDispositionEmitterOpened:
				opened := new(session.EmitterOpened)
				if err := union(outcome.Disposition, opened); err != nil {
					return nil, err
				}
				contract := opened.Contract(nil)
				if contract == nil || contract.BytesLength() != 32 {
					return nil, errors.New("an opened consumer's contract is not a 32-byte fingerprint")
				}
				window := "sequential"
				if opened.WindowType() == session.ConsumerWindowParallelConsumerWindow {
					parallel := new(session.ParallelConsumerWindow)
					if err := union(opened.Window, parallel); err != nil {
						return nil, err
					}
					window = fmt.Sprintf("parallel:%d", parallel.Max())
				}
				lines := []string{fmt.Sprintf("REPLY %d EMITTER_OPENED domain=%s emitter=%s generation=%d contract=%s window=%s ack_timeout=%d retry=%d/%d granted=%d/%d max_batch=%d/%d message=%s",
					id, opened.Domain(), opened.Emitter(), opened.Generation(), hex.EncodeToString(contract.BytesBytes()), window, opened.AckTimeoutNanos(), opened.RetryBackoffNanos(),
					opened.RetryMaxBackoffNanos(), opened.GrantedBatches(), opened.GrantedBytes(), opened.MaxBatchBytes(),
					opened.MaxBatchRows(), text(outcome.Message()))}
				for index := 0; index < opened.FieldsLength(); index++ {
					row := new(session.RowField)
					opened.Fields(row, index)
					parsed, err := readField(row)
					if err != nil {
						return nil, err
					}
					lines = append(lines, parsed.line("FIELD"))
				}
				return lines, nil
			case session.OpenEmitterDispositionEmitterRefused:
				refused := new(session.EmitterRefused)
				if err := union(outcome.Disposition, refused); err != nil {
					return nil, err
				}
				refusal := refused.Refusal()
				if refusal == nil {
					return nil, errors.New("emitter refusal is absent")
				}
				recovery := refused.Recovery()
				if recovery == nil {
					return nil, errors.New("emitter refusal recovery is absent")
				}
				return []string{fmt.Sprintf("REPLY %d EMITTER_REFUSED refusal=%s recovery=%s message=%s", id,
					session.EnumNamesEmitterOpenRefusal[*refusal], session.EnumNamesRefusalRecovery[*recovery],
					text(outcome.Message()))}, nil
			}
		case session.ReplyBodyReadEmitterBatchOutcome:
			outcome := new(session.ReadEmitterBatchOutcome)
			if err := union(value.Body, outcome); err != nil {
				return nil, err
			}
			switch outcome.DispositionType() {
			case session.ReadEmitterDispositionEmitterBatchReceived:
				batch := new(session.EmitterBatchReceived)
				if err := union(outcome.Disposition, batch); err != nil {
					return nil, err
				}
				branch := "none"
				if bytes := batch.BranchFingerprintBytes(); bytes != nil {
					branch = hex.EncodeToString(bytes)
				}
				return []string{fmt.Sprintf("REPLY %d EMITTER_BATCH identity=%s reference=%s source=%s branch=%s body=%s members=%d now=%d",
					id, hex.EncodeToString(batch.IdentityBytes()), hex.EncodeToString(batch.ReferenceBytes()),
					batch.SourceRelay(), branch, hex.EncodeToString(batch.BatchBytes()), batch.Members(),
					batch.ExecutionNowUnixNanos())}, nil
			case session.ReadEmitterDispositionEmitterConsumerEnded:
				return []string{fmt.Sprintf("REPLY %d EMITTER_ENDED message=%s", id, text(outcome.Message()))}, nil
			}
		case session.ReplyBodySettleEmitterBatchOutcome:
			outcome := new(session.SettleEmitterBatchOutcome)
			if err := union(value.Body, outcome); err != nil {
				return nil, err
			}
			disposition := outcome.Disposition()
			if disposition == nil {
				return nil, errors.New("emitter settlement is absent")
			}
			return []string{fmt.Sprintf("REPLY %d EMITTER_SETTLED disposition=%s message=%s", id,
				session.EnumNamesEmitterSettlement[*disposition], text(outcome.Message()))}, nil
		case session.ReplyBodyCloseEmitterOutcome:
			outcome := new(session.CloseEmitterOutcome)
			if err := union(value.Body, outcome); err != nil {
				return nil, err
			}
			disposition := outcome.Disposition()
			if disposition == nil {
				return nil, errors.New("emitter close disposition is absent")
			}
			return []string{fmt.Sprintf("REPLY %d EMITTER_CLOSE disposition=%s message=%s", id,
				session.EnumNamesEmitterCloseDisposition[*disposition], text(outcome.Message()))}, nil
		case session.ReplyBodyRequestProgress:
			progress := new(session.RequestProgress)
			if err := union(value.Body, progress); err != nil {
				return nil, err
			}
			waiting := progress.Waiting(nil)
			if waiting == nil {
				return []string{fmt.Sprintf("REPLY %d PROGRESS", id)}, nil
			}
			if waiting.Kind() == nil {
				return nil, errors.New("waiting operation lacks its kind")
			}
			operation := "none"
			if waiting.Id() != nil {
				operation = string(waiting.Id())
			}
			return []string{fmt.Sprintf("REPLY %d PROGRESS WAITING id=%s kind=%s since=%d", id, operation, session.EnumNamesWaitingOperationKind[*waiting.Kind()], waiting.SinceUnixNanos())}, nil
		}
		return nil, fmt.Errorf("the corpus holds no %s reply", value.BodyType())
	case session.ServerBodySubscriptionRows:
		rows := new(session.SubscriptionRows)
		if err := union(message.Body, rows); err != nil {
			return nil, err
		}
		handle := rows.Subscription(nil)
		batch := rows.Batch(nil)
		if handle == nil || batch == nil {
			return nil, errors.New("subscription rows lack their handle or batch")
		}
		lines := []string{fmt.Sprintf("EVENT ROWS name=%s generation=%d", handle.Name(), handle.Generation())}
		key := ""
		if branchKey := batch.BranchKey(nil); branchKey != nil {
			rendered, err := renderCells(branchKey.CellsLength(), branchKey.Cells, keys)
			if err != nil {
				return nil, err
			}
			key = rendered
		}
		for index := 0; index < batch.RowsLength(); index++ {
			row := new(session.Row)
			batch.Rows(row, index)
			rendered, err := renderCells(row.CellsLength(), row.Cells, fields)
			if err != nil {
				return nil, err
			}
			lines = append(lines, "ROW ["+key+"] "+rendered)
		}
		return lines, nil
	case session.ServerBodySubscriptionEnded:
		ended := new(session.SubscriptionEnded)
		if err := union(message.Body, ended); err != nil {
			return nil, err
		}
		handle := ended.Subscription(nil)
		reason := ended.Reason()
		if handle == nil || reason == nil {
			return nil, errors.New("an ended subscription lacks its handle or reason")
		}
		return []string{fmt.Sprintf("EVENT ENDED name=%s generation=%d reason=%s message=%s",
			handle.Name(), handle.Generation(), session.EnumNamesSubscriptionEndReason[*reason],
			text(ended.Message()))}, nil
	case session.ServerBodyDomainClockObserved:
		observed := new(session.DomainClockObserved)
		if err := union(message.Body, observed); err != nil {
			return nil, err
		}
		clock := observed.Clock(nil)
		if clock == nil {
			return nil, errors.New("an observed clock is missing")
		}
		line, err := clockLine(clock)
		if err != nil {
			return nil, err
		}
		return []string{"EVENT DOMAIN_CLOCK domain=" + string(observed.Domain()), line}, nil
	case session.ServerBodyDomainClockTicked:
		ticked := new(session.DomainClockTicked)
		if err := union(message.Body, ticked); err != nil {
			return nil, err
		}
		return []string{fmt.Sprintf("EVENT DOMAIN_CLOCK_TICK domain=%s generation=%d id=%d boundary=%d authority_utc=%d serving_logical=%d",
			ticked.Domain(), ticked.Generation(), ticked.TickId(), ticked.LogicalBoundaryUnixNanos(),
			ticked.AuthorityUtcUnixNanos(), ticked.ServingLogicalUnixNanos())}, nil
	case session.ServerBodyDomainClockAttachmentEnded:
		ended := new(session.DomainClockAttachmentEnded)
		if err := union(message.Body, ended); err != nil {
			return nil, err
		}
		reason := ended.Reason()
		if reason == nil {
			return nil, errors.New("an ended attachment has no reason")
		}
		return []string{fmt.Sprintf("EVENT DOMAIN_CLOCK_ENDED domain=%s reason=%s", ended.Domain(),
			session.EnumNamesDomainClockAttachmentEndReason[*reason])}, nil
	case session.ServerBodyProducerAdmissionChanged:
		changed := new(session.ProducerAdmissionChanged)
		if err := union(message.Body, changed); err != nil {
			return nil, err
		}
		admission := changed.Admission()
		if admission == nil {
			return nil, errors.New("an admission change has no admission state")
		}
		return []string{fmt.Sprintf("EVENT PRODUCER_ADMISSION producer=%d admission=%s",
			changed.Producer(), session.EnumNamesProducerAdmission[*admission])}, nil
	case session.ServerBodyRefusedOpenAvailable:
		available := new(session.RefusedOpenAvailable)
		if err := union(message.Body, available); err != nil {
			return nil, err
		}
		kind := available.Kind()
		if kind == nil {
			return nil, errors.New("an available refused open has no kind")
		}
		if available.RequestId() == 0 {
			return nil, errors.New("an available refused open names request zero")
		}
		return []string{fmt.Sprintf("EVENT REFUSED_OPEN_AVAILABLE kind=%s request=%d",
			session.EnumNamesRefusedOpenKind[*kind], available.RequestId())}, nil
	case session.ServerBodyLeaderWriteReady:
		if err := union(message.Body, new(session.LeaderWriteReady)); err != nil {
			return nil, err
		}
		return []string{"EVENT LEADER_WRITE_READY"}, nil
	case session.ServerBodyProducerEnded:
		ended := new(session.ProducerEnded)
		if err := union(message.Body, ended); err != nil {
			return nil, err
		}
		reason := ended.Reason()
		if reason == nil {
			return nil, errors.New("an ended producer has no reason")
		}
		return []string{fmt.Sprintf("EVENT PRODUCER_ENDED producer=%d reason=%s message=%s",
			ended.Producer(), session.EnumNamesProducerEndReason[*reason], text(ended.Message()))}, nil
	case session.ServerBodyServerNotice:
		notice := new(session.ServerNotice)
		if err := union(message.Body, notice); err != nil {
			return nil, err
		}
		level := notice.Level()
		if level == nil {
			return nil, errors.New("a notice has no level")
		}
		kind := notice.Kind()
		if kind == nil {
			return nil, errors.New("a notice has no kind")
		}
		reported := ""
		if noticeError := notice.Error(nil); noticeError != nil {
			class := noticeError.Class()
			if class == nil {
				return nil, errors.New("a notice error has no class")
			}
			node := noticeError.Node(nil)
			if node == nil {
				return nil, errors.New("a notice error has no node")
			}
			nodeKind := node.Kind()
			if nodeKind == nil {
				return nil, errors.New("a notice error's node has no kind")
			}
			reported = fmt.Sprintf(" error=%s node=%s/%s", session.EnumNamesErrorClass[*class],
				session.EnumNamesModelKind[*nodeKind], node.Name())
		}
		return []string{fmt.Sprintf("EVENT NOTICE level=%s kind=%s message=%s%s",
			session.EnumNamesNoticeLevel[*level], session.EnumNamesNoticeKind[*kind],
			text(notice.Message()), reported)}, nil
	}
	return nil, fmt.Errorf("the corpus holds no %s message", message.BodyType())
}

func clientLines(frame []byte) ([]string, error) {
	if err := frameRoot(frame, "NXCM"); err != nil {
		return nil, err
	}
	message := session.GetRootAsClientMessage(frame, 0)
	lines, err := clientRequestLines(message)
	if err != nil {
		return nil, err
	}
	if progress := message.ProgressIntervalMs(); progress != nil {
		lines = append(lines, fmt.Sprintf("REQUEST %d PROGRESS_INTERVAL ms=%d", message.RequestId(), *progress))
	}
	return lines, nil
}

func clientRequestLines(message *session.ClientMessage) ([]string, error) {
	id := message.RequestId()
	var table tableOf
	if err := union(message.Request, &table); err != nil {
		return nil, err
	}
	switch message.RequestType() {
	case session.ClientRequestCommandRequest:
		command := new(session.CommandRequest)
		command.Init(table.Bytes, table.Pos)
		position := "none"
		if expected := command.ExpectedTransactionPosition(); expected != nil {
			position = fmt.Sprintf("%d", *expected)
		}
		preview := "none"
		if expected := command.ExpectedPreview(nil); expected != nil {
			basis := expected.PlanningBasis(nil)
			if basis == nil || basis.BytesLength() != 32 {
				return nil, errors.New("a preview's planning basis is not a 32-byte fingerprint")
			}
			preview = fmt.Sprintf("%s/%d/%s", expected.TransactionId(), expected.Position(),
				hex.EncodeToString(basis.BytesBytes()))
		}
		return []string{fmt.Sprintf(
			"REQUEST %d COMMAND query=%s domain=%s reference=%s expected_position=%s expected_preview=%s",
			id, text(command.Query()), orNone(command.Domain()), command.ExecutionReference(), position,
			preview)}, nil
	case session.ClientRequestSubscribeRequest:
		subscribe := new(session.SubscribeRequest)
		subscribe.Init(table.Bytes, table.Pos)
		kind := subscribe.SubscriptionType()
		if kind == nil {
			return nil, errors.New("a subscribe request has no type")
		}
		lines := []string{fmt.Sprintf("REQUEST %d SUBSCRIBE domain=%s statement=%s type=%s", id,
			subscribe.Domain(), text(subscribe.Statement()), session.EnumNamesSubscriptionType[*kind])}
		if expected := subscribe.ExpectedSchema(nil); expected != nil {
			_, _, schema, err := rowSchemaLines(expected)
			if err != nil {
				return nil, err
			}
			lines = append(lines, "EXPECTED_SCHEMA")
			lines = append(lines, schema...)
		}
		return lines, nil
	case session.ClientRequestSuggestRequest:
		suggest := new(session.SuggestRequest)
		suggest.Init(table.Bytes, table.Pos)
		return []string{fmt.Sprintf(
			"REQUEST %d SUGGEST input=%s cursor=%d domain=%s page_size=%d continuation=%s",
			id, text(suggest.Input()), suggest.Cursor(), orNone(suggest.Domain()),
			suggest.PageSize(), orNone(suggest.Continuation()))}, nil
	case session.ClientRequestChoiceLookupRequest:
		lookup := new(session.ChoiceLookupRequest)
		lookup.Init(table.Bytes, table.Pos)
		target := lookup.Target()
		if target == nil {
			return nil, errors.New("a choice lookup has no target")
		}
		dependencies := make([]string, 0, lookup.DependenciesLength())
		for index := 0; index < lookup.DependenciesLength(); index++ {
			selection := new(session.ChoiceSelection)
			if !lookup.Dependencies(selection, index) {
				return nil, errors.New("a choice dependency is missing")
			}
			var selected tableOf
			if err := union(selection.Value, &selected); err != nil {
				return nil, err
			}
			value, err := choiceValue(selection.ValueType(), selected)
			if err != nil {
				return nil, err
			}
			dependencies = append(dependencies, value)
		}
		return []string{fmt.Sprintf(
			"REQUEST %d CHOICE target=%s dependencies=[%s] search=%s page_size=%d cursor=%s",
			id, session.EnumNamesChoiceTarget[*target], strings.Join(dependencies, ","),
			text(lookup.Search()), lookup.PageSize(), orNone(lookup.PageCursor()))}, nil
	case session.ClientRequestCancelRequest:
		cancel := new(session.CancelRequest)
		cancel.Init(table.Bytes, table.Pos)
		return []string{fmt.Sprintf("REQUEST %d CANCEL target=%d", id, cancel.TargetRequestId())}, nil
	case session.ClientRequestAttachDomainClockRequest:
		attach := new(session.AttachDomainClockRequest)
		attach.Init(table.Bytes, table.Pos)
		return []string{fmt.Sprintf("REQUEST %d ATTACH_DOMAIN_CLOCK domain=%s", id, attach.Domain())}, nil
	case session.ClientRequestDetachDomainClockRequest:
		detach := new(session.DetachDomainClockRequest)
		detach.Init(table.Bytes, table.Pos)
		return []string{fmt.Sprintf("REQUEST %d DETACH_DOMAIN_CLOCK domain=%s", id, detach.Domain())}, nil
	case session.ClientRequestOpenIngestorRequest:
		open := new(session.OpenIngestorRequest)
		open.Init(table.Bytes, table.Pos)
		lines := []string{fmt.Sprintf("REQUEST %d OPEN_INGESTOR domain=%s ingestor=%s batches=%d bytes=%d",
			id, open.Domain(), open.Ingestor(), open.MaxOutstandingBatches(), open.MaxOutstandingBytes())}
		for index := 0; index < open.ExpectedFieldsLength(); index++ {
			row := new(session.RowField)
			open.ExpectedFields(row, index)
			parsed, err := readField(row)
			if err != nil {
				return nil, err
			}
			lines = append(lines, parsed.line("FIELD"))
		}
		return lines, nil
	case session.ClientRequestProducerCreditRequest:
		credit := new(session.ProducerCreditRequest)
		credit.Init(table.Bytes, table.Pos)
		return []string{fmt.Sprintf("REQUEST %d PRODUCER_CREDIT producer=%d bytes=%d", id, credit.Producer(),
			credit.Bytes())}, nil
	case session.ClientRequestSubmitBatchRequest:
		submit := new(session.SubmitBatchRequest)
		submit.Init(table.Bytes, table.Pos)
		return []string{fmt.Sprintf("REQUEST %d SUBMIT_BATCH producer=%d credit=%d batch=%s", id,
			submit.Producer(), submit.Credit(), hex.EncodeToString(submit.BatchBytes()))}, nil
	case session.ClientRequestCloseIngestorRequest:
		closing := new(session.CloseIngestorRequest)
		closing.Init(table.Bytes, table.Pos)
		return []string{fmt.Sprintf("REQUEST %d CLOSE_INGESTOR producer=%d", id, closing.Producer())}, nil
	case session.ClientRequestOpenEmitterRequest:
		open := new(session.OpenEmitterRequest)
		open.Init(table.Bytes, table.Pos)
		lines := []string{fmt.Sprintf("REQUEST %d OPEN_EMITTER domain=%s emitter=%s batches=%d bytes=%d",
			id, open.Domain(), open.Emitter(), open.MaxOutstandingBatches(), open.MaxOutstandingBytes())}
		for index := 0; index < open.ExpectedFieldsLength(); index++ {
			row := new(session.RowField)
			open.ExpectedFields(row, index)
			parsed, err := readField(row)
			if err != nil {
				return nil, err
			}
			lines = append(lines, parsed.line("FIELD"))
		}
		return lines, nil
	case session.ClientRequestReadEmitterBatchRequest:
		read := new(session.ReadEmitterBatchRequest)
		read.Init(table.Bytes, table.Pos)
		return []string{fmt.Sprintf("REQUEST %d READ_EMITTER_BATCH consumer=%d", id, read.Consumer())}, nil
	case session.ClientRequestSettleEmitterBatchRequest:
		settle := new(session.SettleEmitterBatchRequest)
		settle.Init(table.Bytes, table.Pos)
		decision := "ack"
		if selected := settle.Decision(); selected != nil {
			switch *selected {
			case session.EmitterBatchDecisionRetry:
				decision = "retry"
			case session.EmitterBatchDecisionReject:
				decision = "reject:" + text(settle.Reason())
			}
		}
		return []string{fmt.Sprintf("REQUEST %d SETTLE_EMITTER_BATCH consumer=%d reference=%s decision=%s",
			id, settle.Consumer(), hex.EncodeToString(settle.ReferenceBytes()), decision)}, nil
	case session.ClientRequestCloseEmitterRequest:
		close := new(session.CloseEmitterRequest)
		close.Init(table.Bytes, table.Pos)
		return []string{fmt.Sprintf("REQUEST %d CLOSE_EMITTER consumer=%d", id, close.Consumer())}, nil
	}
	return nil, fmt.Errorf("the corpus holds no %s request", message.RequestType())
}

func corpus(directory string) error {
	entries, err := os.ReadDir(directory)
	if err != nil {
		return err
	}
	var files []string
	for _, entry := range entries {
		switch filepath.Ext(entry.Name()) {
		case ".nxcm", ".nxsm", ".nxbq", ".nxbd", ".nxrm", ".nxrr", ".nxum", ".nxur":
			files = append(files, entry.Name())
		}
	}
	sort.Strings(files)
	opened, err := os.ReadFile(filepath.Join(directory, openedFrame))
	if err != nil {
		return err
	}
	_, fields, keys, _, err := schemaLines(opened)
	if err != nil {
		return err
	}
	for _, file := range files {
		frame, err := os.ReadFile(filepath.Join(directory, file))
		if err != nil {
			return err
		}
		var lines []string
		switch filepath.Ext(file) {
		case ".nxcm":
			lines, err = clientLines(frame)
		case ".nxbq":
			lines, err = downloadRequestLines(frame)
		case ".nxbd":
			lines, err = downloadLines(frame)
		case ".nxrm":
			lines, err = restoreLines(frame)
		case ".nxrr":
			lines, err = restoreReplyLines(frame)
		case ".nxum":
			lines, err = uploadLines(frame)
		case ".nxur":
			lines, err = uploadReplyLines(frame)
		default:
			lines, err = serverLines(frame, fields, keys)
		}
		if err != nil {
			return fmt.Errorf("%s: %w", file, err)
		}
		report("FRAME " + file)
		for _, line := range lines {
			report(line)
		}
	}
	return nil
}

// optionalNumber renders an optional scalar, or `none` when the frame omits it.
func optionalNumber[T uint32 | uint64](value *T) string {
	if value == nil {
		return "none"
	}
	return fmt.Sprintf("%d", *value)
}

// branchFingerprint renders a branch fingerprint, which must be exactly 32 bytes.
func branchFingerprint(fingerprint *session.Fingerprint) (string, error) {
	if fingerprint == nil || fingerprint.BytesLength() != 32 {
		return "", errors.New("a branch is not a 32-byte fingerprint")
	}
	return hex.EncodeToString(fingerprint.BytesBytes()), nil
}

func statePlacement(kind session.PlacementUnit, read func(*flatbuffers.Table) bool) (string, error) {
	placement := "single"
	switch kind {
	case session.PlacementUnitSingleUnit:
	case session.PlacementUnitPartitionUnit:
		value := new(session.PartitionUnit)
		if err := union(read, value); err != nil {
			return "", err
		}
		placement = fmt.Sprintf("partition:%d", value.Partition())
	case session.PlacementUnitInstanceUnit:
		value := new(session.InstanceUnit)
		if err := union(read, value); err != nil {
			return "", err
		}
		placement = fmt.Sprintf("instance:%d", value.Instance())
	default:
		return "", errors.New("unknown inspection placement")
	}
	return placement, nil
}

func stateUnitLines(unit *session.StateInspectionUnit) ([]string, error) {
	placement, err := statePlacement(unit.UnitType(), unit.Unit)
	if err != nil {
		return nil, err
	}
	lines := []string{"STATE_PLACEMENT " + placement}
	origin := unit.Origin(nil)
	counts := unit.Counts(nil)
	if origin == nil || counts == nil || origin.Stage() == nil {
		return nil, errors.New("inspection lacks origin or counts")
	}
	replicas := []string{}
	for r := 0; r < unit.ReplicasLength(); r++ {
		replicas = append(replicas, string(unit.Replicas(r)))
	}
	lines = append(lines, fmt.Sprintf("STATE_UNIT owner=%s replicas=%s node=%s incarnation=%d fingerprint=%s generation=%d revision=%d stage=%s branches=%d rows=%d bytes=%d", unit.Owner(), strings.Join(replicas, ","), origin.Node(), origin.Incarnation(), hex.EncodeToString(origin.FingerprintBytes()), origin.Generation(), origin.Revision(), session.EnumNamesStateInspectionStage[*origin.Stage()], counts.Branches(), counts.Rows(), counts.Bytes()))
	return lines, nil
}

func wasmStateRecordLines(id uint64, record *session.WasmStateRecord) ([]string, error) {
	switch record.BodyType() {
	case session.WasmStateRecordBodyWasmStateReadStarted:
		start := new(session.WasmStateReadStarted)
		if err := union(record.Body, start); err != nil {
			return nil, err
		}
		entity, binding, format := start.Entity(nil), start.Binding(nil), start.Format()
		if entity == nil || binding == nil || format == nil {
			return nil, errors.New("a WASM read lacks its entity, binding or format")
		}
		node := entity.Node(nil)
		if node == nil || node.Kind() == nil {
			return nil, errors.New("a WASM read lacks its node identity")
		}
		return []string{
			fmt.Sprintf("REPLY %d WASM_STATE_STARTED statement=%d format=%s units=%d", id, start.Statement(), session.EnumNamesWasmInspectionFormat[*format], start.UnitCount()),
			fmt.Sprintf("STATE domain=%s kind=%s name=%s", entity.Domain(), session.EnumNamesModelKind[*node.Kind()], node.Name()),
			fmt.Sprintf("STATE_WASM_BINDING resource=%s version=%d file=%s", binding.Resource(), binding.Version(), binding.File()),
		}, nil
	case session.WasmStateRecordBodyWasmStateUnitRecord:
		value := new(session.WasmStateUnitRecord)
		if err := union(record.Body, value); err != nil {
			return nil, err
		}
		unit, state := value.Unit(nil), value.State(nil)
		if unit == nil || state == nil {
			return nil, errors.New("a WASM unit record lacks its unit facts")
		}
		header, err := stateUnitLines(unit)
		if err != nil {
			return nil, err
		}
		facts, err := wasmUnitLines(state)
		if err != nil {
			return nil, err
		}
		lines := append([]string{fmt.Sprintf("REPLY %d WASM_STATE_UNIT", id)}, header...)
		return append(lines, facts...), nil
	case session.WasmStateRecordBodyWasmStateBranchRecord:
		branch := new(session.WasmStateBranchRecord)
		if err := union(record.Body, branch); err != nil {
			return nil, err
		}
		placement, err := statePlacement(branch.UnitType(), branch.Unit)
		if err != nil {
			return nil, err
		}
		entry := branch.Entry(nil)
		if entry == nil {
			return nil, errors.New("a WASM branch record lacks its entry")
		}
		facts, err := wasmBranchLines(entry)
		if err != nil {
			return nil, err
		}
		lines := []string{fmt.Sprintf("REPLY %d WASM_STATE_BRANCH placement=%s continuation=%s", id, placement, branch.Continuation())}
		return append(lines, facts...), nil
	case session.WasmStateRecordBodyWasmStateReadCompleted:
		value := new(session.WasmStateReadCompleted)
		if err := union(record.Body, value); err != nil {
			return nil, err
		}
		counts := value.Counts(nil)
		if counts == nil {
			return nil, errors.New("a completed WASM read lacks its counts")
		}
		return []string{fmt.Sprintf("REPLY %d WASM_STATE_COMPLETED branches=%d rows=%d bytes=%d continuation=%s", id, counts.Branches(), counts.Rows(), counts.Bytes(), orNone(value.Continuation()))}, nil
	default:
		return nil, fmt.Errorf("unknown WASM state record %d", record.BodyType())
	}
}

// describeRecordLines renders one part of a streamed DESCRIBE under the request it answers: its
// kind, the typed facts it carries, then each line a reader prints for it. The request's terminal
// outcome follows the last part as an ordinary command outcome.
func describeRecordLines(id uint64, record *session.DescribeRecord) ([]string, error) {
	switch record.BodyType() {
	case session.DescribeRecordBodyDescribeStarted:
		start := new(session.DescribeStarted)
		if err := union(record.Body, start); err != nil {
			return nil, err
		}
		entity := start.Entity(nil)
		if entity == nil {
			return nil, errors.New("a description lacks its entity")
		}
		node := entity.Node(nil)
		if node == nil || node.Kind() == nil {
			return nil, errors.New("a description lacks its node identity")
		}
		lines := []string{
			fmt.Sprintf("REPLY %d DESCRIBE_STARTED statement=%d units=%d", id, start.Statement(), start.UnitCount()),
			fmt.Sprintf("STATE domain=%s kind=%s name=%s", entity.Domain(), session.EnumNamesModelKind[*node.Kind()], node.Name()),
		}
		return describeLines(lines, start.LinesLength(), start.Lines), nil
	case session.DescribeRecordBodyDescribeUnitRecord:
		unit := new(session.DescribeUnitRecord)
		if err := union(record.Body, unit); err != nil {
			return nil, err
		}
		placement, err := statePlacement(unit.UnitType(), unit.Unit)
		if err != nil {
			return nil, err
		}
		lines := []string{fmt.Sprintf("REPLY %d DESCRIBE_UNIT placement=%s owner=%s", id, placement, orNone(unit.Owner()))}
		switch unit.ResultType() {
		case session.DescribeUnitResultStateInspectionCounts:
			counts := new(session.StateInspectionCounts)
			if err := union(unit.Result, counts); err != nil {
				return nil, err
			}
			resident := "none"
			if memory := counts.ResidentMemory(nil); memory != nil {
				resident = fmt.Sprintf("private:%d,shared_input:%d", memory.PrivateBytes(), memory.SharedInputBytes())
			}
			lines = append(lines, fmt.Sprintf("DESCRIBE_COUNTS branches=%d rows=%d bytes=%d resident_memory=%s", counts.Branches(), counts.Rows(), counts.Bytes(), resident))
		case session.DescribeUnitResultInferencerUnitFacts:
			facts := new(session.InferencerUnitFacts)
			if err := union(unit.Result, facts); err != nil {
				return nil, err
			}
			lines = append(lines, fmt.Sprintf("DESCRIBE_INFERENCER branches=%d state_bytes=%d sessions=%d session_bytes=%d run_bytes=%d published_revision=%s persisted_revision=%s", facts.Branches(), facts.StateBytes(), facts.Sessions(), facts.SessionBytes(), facts.RunBytes(), optionalNumber(facts.PublishedRevision()), optionalNumber(facts.PersistedRevision())))
			replica := new(session.InferencerReplicaFacts)
			for r := 0; r < facts.ReplicasLength(); r++ {
				if !facts.Replicas(replica, r) {
					return nil, errors.New("an inferencer replica is missing")
				}
				lines = append(lines, fmt.Sprintf("DESCRIBE_REPLICA node=%s replicated_revision=%s", replica.Node(), optionalNumber(replica.ReplicatedRevision())))
			}
		case session.DescribeUnitResultStateInspectionRefused:
			reason, err := describeRefusal(unit.Result)
			if err != nil {
				return nil, err
			}
			lines = append(lines, "DESCRIBE_REFUSED reason="+reason)
		default:
			return nil, fmt.Errorf("unknown description unit result %d", unit.ResultType())
		}
		return describeLines(lines, unit.LinesLength(), unit.Lines), nil
	case session.DescribeRecordBodyDescribeMetricsRecord:
		metrics := new(session.DescribeMetricsRecord)
		if err := union(record.Body, metrics); err != nil {
			return nil, err
		}
		return describeLines([]string{fmt.Sprintf("REPLY %d DESCRIBE_METRICS", id)}, metrics.LinesLength(), metrics.Lines), nil
	case session.DescribeRecordBodyDescribeDetailsRecord:
		details := new(session.DescribeDetailsRecord)
		if err := union(record.Body, details); err != nil {
			return nil, err
		}
		return describeLines([]string{fmt.Sprintf("REPLY %d DESCRIBE_DETAILS", id)}, details.LinesLength(), details.Lines), nil
	case session.DescribeRecordBodyDescribeParametrizerOwner:
		owner := new(session.DescribeParametrizerOwner)
		if err := union(record.Body, owner); err != nil {
			return nil, err
		}
		lines := []string{fmt.Sprintf("REPLY %d DESCRIBE_PARAMETRIZER_OWNER owner=%s", id, orNone(owner.Owner()))}
		unit := new(session.DescribeParametrizerUnit)
		for u := 0; u < owner.UnitsLength(); u++ {
			if !owner.Units(unit, u) {
				return nil, errors.New("a parametrizer unit is missing")
			}
			node := unit.Node(nil)
			if node == nil || node.Kind() == nil {
				return nil, errors.New("a parametrizer unit lacks its node identity")
			}
			placement, err := statePlacement(unit.UnitType(), unit.Unit)
			if err != nil {
				return nil, err
			}
			var result string
			switch unit.ResultType() {
			case session.ParametrizerUnitResultParametrizerUnitCounts:
				counts := new(session.ParametrizerUnitCounts)
				if err := union(unit.Result, counts); err != nil {
					return nil, err
				}
				result = fmt.Sprintf("held=%d claiming=%d waiting=%d claimed=%d", counts.Held(), counts.Claiming(), counts.Waiting(), counts.Claimed())
			case session.ParametrizerUnitResultStateInspectionRefused:
				reason, err := describeRefusal(unit.Result)
				if err != nil {
					return nil, err
				}
				result = "refused=" + reason
			default:
				return nil, fmt.Errorf("unknown parametrizer unit result %d", unit.ResultType())
			}
			lines = append(lines, fmt.Sprintf("DESCRIBE_PARAMETRIZER_UNIT kind=%s name=%s placement=%s %s", session.EnumNamesModelKind[*node.Kind()], node.Name(), placement, result))
		}
		return describeLines(lines, owner.LinesLength(), owner.Lines), nil
	case session.DescribeRecordBodyDescribeParametrizerTotals:
		totals := new(session.DescribeParametrizerTotals)
		if err := union(record.Body, totals); err != nil {
			return nil, err
		}
		var result string
		switch totals.ResultType() {
		case session.ParametrizerTotalsResultParametrizerKeyTotals:
			keys := new(session.ParametrizerKeyTotals)
			if err := union(totals.Result, keys); err != nil {
				return nil, err
			}
			result = fmt.Sprintf("pending=%d claimed=%d", keys.Pending(), keys.Claimed())
		case session.ParametrizerTotalsResultStateInspectionRefused:
			reason, err := describeRefusal(totals.Result)
			if err != nil {
				return nil, err
			}
			result = "refused=" + reason
		default:
			return nil, fmt.Errorf("unknown parametrizer totals result %d", totals.ResultType())
		}
		pending, claimed := totals.PendingLine(), totals.ClaimedLine()
		if pending == nil || claimed == nil {
			return nil, errors.New("parametrizer totals lack their lines")
		}
		return []string{
			fmt.Sprintf("REPLY %d DESCRIBE_PARAMETRIZER_TOTALS %s", id, result),
			"DESCRIBE_LINE " + text(pending),
			"DESCRIBE_LINE " + text(claimed),
		}, nil
	default:
		return nil, fmt.Errorf("unknown description record %d", record.BodyType())
	}
}

// describeLines appends a DESCRIBE_LINE for each line a reader prints, as UTF-8 bytes.
func describeLines(lines []string, length int, line func(int) []byte) []string {
	for l := 0; l < length; l++ {
		lines = append(lines, "DESCRIBE_LINE "+text(line(l)))
	}
	return lines
}

// describeRefusal names the typed reason a refused part of a description carries.
func describeRefusal(read func(*flatbuffers.Table) bool) (string, error) {
	refused := new(session.StateInspectionRefused)
	if err := union(read, refused); err != nil {
		return "", err
	}
	reason := refused.Reason()
	if reason == nil {
		return "", errors.New("a refused part of a description has no reason")
	}
	return session.EnumNamesStateInspectionRejection[*reason], nil
}

// wasmReplicas renders the replicas of a unit or of a branch's newest save, each with the revision
// it reported.
func wasmReplicas(count int, at func(*session.WasmReplicaFacts, int) bool) (string, error) {
	replicas := []string{}
	for i := 0; i < count; i++ {
		replica := new(session.WasmReplicaFacts)
		if !at(replica, i) {
			return "", errors.New("a WASM replica is missing")
		}
		replicas = append(replicas, fmt.Sprintf("%s:%s", replica.Node(), optionalNumber(replica.ReplicatedRevision())))
	}
	return strings.Join(replicas, ","), nil
}

// wasmUnitLines renders one unit's WASM guest-state counts and revisions and its latest reset.
func wasmUnitLines(state *session.WasmUnitStateFacts) ([]string, error) {
	checkpoints := state.Checkpoints(nil)
	progress := state.Progress(nil)
	recoveries := state.Recoveries(nil)
	if checkpoints == nil || progress == nil || recoveries == nil {
		return nil, errors.New("a WASM unit lacks its counts or its revisions")
	}
	replicas, err := wasmReplicas(progress.ReplicasLength(), progress.Replicas)
	if err != nil {
		return nil, err
	}
	lines := []string{fmt.Sprintf("STATE_WASM_UNIT default_generation=%d entries=%d total=%d empty=%d awaiting_storage=%d awaiting_replicas=%d failed=%d published=%s persisted=%s replicas=%s attempted=%d recovered=%d recovery_failed=%d", state.DefaultGeneration(), state.Entries(), checkpoints.Total(), checkpoints.Empty(), checkpoints.AwaitingStorage(), checkpoints.AwaitingReplicas(), checkpoints.Failed(), optionalNumber(progress.PublishedRevision()), optionalNumber(progress.PersistedRevision()), replicas, recoveries.Attempted(), recoveries.Recovered(), recoveries.Failed())}
	if reset := state.Reset(nil); reset != nil {
		scope := ""
		switch reset.ScopeType() {
		case session.WasmStateScopeWasmUnparametrizedScope:
			scope = "unparametrized"
		case session.WasmStateScopeWasmBranchScope:
			value := new(session.WasmBranchScope)
			if err := union(reset.Scope, value); err != nil {
				return nil, err
			}
			branch, err := branchFingerprint(value.Branch(nil))
			if err != nil {
				return nil, err
			}
			scope = "branch:" + branch
		case session.WasmStateScopeWasmAllBranchesScope:
			scope = "all_branches"
		default:
			return nil, errors.New("unknown WASM reset scope")
		}
		phase, reason, readiness := reset.Phase(), reset.Reason(), reset.Readiness()
		if phase == nil || reason == nil || readiness == nil {
			return nil, errors.New("a WASM reset lacks its phase, reason or readiness")
		}
		lines = append(lines, fmt.Sprintf("STATE_WASM_RESET request=%s scope=%s phase=%s reason=%s generation=%d readiness=%s", reset.Request(), scope, session.EnumNamesWasmResetPhase[*phase], session.EnumNamesWasmResetReason[*reason], reset.Generation(), session.EnumNamesWasmResetReadiness[*readiness]))
	}
	return lines, nil
}

func wasmBranchLines(entry *session.WasmBranchStateFacts) ([]string, error) {
	var lines []string
	branch := "unparametrized"
	if fingerprint := entry.Branch(nil); fingerprint != nil {
		rendered, err := branchFingerprint(fingerprint)
		if err != nil {
			return nil, err
		}
		branch = rendered
	}
	if checkpoint := entry.Checkpoint(nil); checkpoint != nil {
		replicas, err := wasmReplicas(checkpoint.ReplicasLength(), checkpoint.Replicas)
		if err != nil {
			return nil, err
		}
		lines = append(lines, fmt.Sprintf("STATE_WASM_CHECKPOINT branch=%s generation=%d published=%s persisted=%s replicas=%s latest_save_failed=%t", branch, checkpoint.Generation(), optionalNumber(checkpoint.PublishedRevision()), optionalNumber(checkpoint.PersistedRevision()), replicas, checkpoint.LatestSaveFailed()))
	}
	if recovery := entry.Recovery(nil); recovery != nil {
		rejection, outcome := recovery.Rejection(), recovery.Outcome()
		if rejection == nil || outcome == nil {
			return nil, errors.New("a WASM recovery lacks its rejection or outcome")
		}
		lines = append(lines, fmt.Sprintf("STATE_WASM_RECOVERY branch=%s generation=%d rejection=%s request=%s outcome=%s", branch, recovery.Generation(), session.EnumNamesWasmSavedStateRejection[*rejection], recovery.Request(), session.EnumNamesWasmRecoveryOutcome[*outcome]))
	}
	if description := entry.Description(nil); description != nil {
		if entry.Checkpoint(nil) == nil {
			return nil, errors.New("a WASM guest-state description has no checkpoint beside it")
		}
		described, err := wasmDescriptionLines(branch, description)
		if err != nil {
			return nil, err
		}
		lines = append(lines, described...)
	}
	return lines, nil
}

// wasmDescriptionLines prints a guest-state description: its restored generation and revision,
// then its sections with their fields, which are always sensitive, or its failed render's stage
// and diagnostic.
func wasmDescriptionLines(branch string, description *session.WasmGuestStateDescription) ([]string, error) {
	restored := fmt.Sprintf("STATE_WASM_DESCRIPTION branch=%s generation=%d revision=%s", branch, description.Generation(), optionalNumber(description.Revision()))
	switch description.RenderType() {
	case session.WasmGuestStateRenderWasmGuestStateSections:
		described := new(session.WasmGuestStateSections)
		if err := union(description.Render, described); err != nil {
			return nil, err
		}
		lines := []string{fmt.Sprintf("%s outcome=described sections=%d", restored, described.SectionsLength())}
		for i := 0; i < described.SectionsLength(); i++ {
			section := new(session.WasmGuestStateSection)
			described.Sections(section, i)
			lines = append(lines, fmt.Sprintf("STATE_WASM_SECTION branch=%s name=%s rows=%d fields=%d", branch, section.Name(), section.Rows(), section.FieldsLength()))
			for j := 0; j < section.FieldsLength(); j++ {
				row := new(session.RowField)
				section.Fields(row, j)
				decoded, err := readField(row)
				if err != nil {
					return nil, err
				}
				if !decoded.sensitive {
					return nil, fmt.Errorf("guest section %s field %s is not sensitive", section.Name(), decoded.name)
				}
				lines = append(lines, decoded.line("STATE_WASM_FIELD"))
			}
		}
		return lines, nil
	case session.WasmGuestStateRenderWasmGuestStateRenderFailure:
		failure := new(session.WasmGuestStateRenderFailure)
		if err := union(description.Render, failure); err != nil {
			return nil, err
		}
		stage := failure.Stage()
		if stage == nil {
			return nil, errors.New("a failed WASM render lacks its stage")
		}
		name, known := session.EnumNamesWasmGuestStateRenderStage[*stage]
		if !known {
			return nil, fmt.Errorf("undeclared WASM render stage %d", *stage)
		}
		return []string{fmt.Sprintf("%s outcome=failed stage=%s diagnostic=%s", restored, name, text(failure.Diagnostic()))}, nil
	}
	return nil, fmt.Errorf("unknown WASM guest-state render %d", description.RenderType())
}

func stateInspectionLines(state *session.StateInspection) ([]string, error) {
	var lines []string
	switch state.EntityType() {
	case session.StateInspectionEntityDomainNodeInspectionEntity:
		scope := new(session.DomainNodeInspectionEntity)
		if err := union(state.Entity, scope); err != nil {
			return nil, err
		}
		entity := scope.Node(nil)
		if entity == nil || entity.Kind() == nil {
			return nil, errors.New("inspection lacks node identity")
		}
		lines = []string{fmt.Sprintf("STATE domain=%s kind=%s name=%s", scope.Domain(), session.EnumNamesModelKind[*entity.Kind()], entity.Name())}
	case session.StateInspectionEntityClusterLicenseInspectionEntity:
		lines = []string{"STATE scope=cluster_license kind=LICENSE"}
	case session.StateInspectionEntityClusterOperationsInspectionEntity:
		lines = []string{"STATE scope=cluster_operations kind=OPERATIONS"}
	default:
		return nil, errors.New("inspection has unknown entity scope")
	}
	if state.ResultType() == session.StateInspectionResultStateInspectionRefused {
		refused := new(session.StateInspectionRefused)
		if err := union(state.Result, refused); err != nil {
			return nil, err
		}
		if refused.Reason() == nil {
			return nil, errors.New("inspection lacks refusal")
		}
		line := "STATE_REFUSED " + session.EnumNamesStateInspectionRejection[*refused.Reason()]
		if detail := refused.Detail(); len(detail) > 0 {
			line += " " + string(detail)
		}
		return append(lines, line), nil
	}
	if state.ResultType() == session.StateInspectionResultStateTablePage {
		table := new(session.StateTablePage)
		if err := union(state.Result, table); err != nil {
			return nil, err
		}
		lines = append(lines, fmt.Sprintf("STATE_TABLE table=%s rows=%d continuation=%s", table.Name(), table.Rows(), orNone(table.Continuation())))
		var fields []field
		for i := 0; i < table.ColumnsLength(); i++ {
			column := new(session.StateTableColumn)
			table.Columns(column, i)
			scope := column.Scope()
			if scope == nil {
				return nil, errors.New("state table column lacks scope")
			}
			row := column.Field(nil)
			if row == nil {
				return nil, errors.New("state table column lacks field")
			}
			parsed, err := readField(row)
			if err != nil {
				return nil, err
			}
			fields = append(fields, parsed)
			lines = append(lines, parsed.line("COLUMN "+session.EnumNamesStateTableColumnScope[*scope]))
		}
		for f := 0; f < table.FramesLength(); f++ {
			frame := new(session.StateRowFrame)
			table.Frames(frame, f)
			bytes := frame.DataBytes()
			if err := frameRoot(bytes, "NXRB"); err != nil {
				return nil, err
			}
			batch := new(session.RowBatch)
			batch.Init(bytes, flatbuffers.GetUOffsetT(bytes))
			if batch.BranchKey(nil) != nil {
				return nil, errors.New("state table frame carries a branch key")
			}
			for r := 0; r < batch.RowsLength(); r++ {
				row := new(session.Row)
				batch.Rows(row, r)
				rendered, err := renderCells(row.CellsLength(), row.Cells, fields)
				if err != nil {
					return nil, err
				}
				lines = append(lines, "ROW [] "+rendered)
			}
		}
		return lines, nil
	}
	if state.ResultType() != session.StateInspectionResultStateInspectionPage {
		return nil, errors.New("unknown inspection result")
	}
	page := new(session.StateInspectionPage)
	if err := union(state.Result, page); err != nil {
		return nil, err
	}
	counts := page.Counts(nil)
	if counts == nil {
		return nil, errors.New("inspection lacks counts")
	}
	lines = append(lines, fmt.Sprintf("STATE_PAGE branches=%d rows=%d bytes=%d units=%d continuation=%s", counts.Branches(), counts.Rows(), counts.Bytes(), page.UnitCount(), orNone(page.Continuation())))
	for i := 0; i < page.UnitsLength(); i++ {
		unit := new(session.StateInspectionUnit)
		page.Units(unit, i)
		header, err := stateUnitLines(unit)
		if err != nil {
			return nil, err
		}
		lines = append(lines, header...)
		for j := 0; j < unit.SectionsLength(); j++ {
			section := new(session.StateInspectionSection)
			unit.Sections(section, j)
			watermarks := "none"
			if marks := section.Watermarks(nil); marks != nil {
				watermarks = fmt.Sprintf("%d,%d", marks.Low(), marks.High())
			}
			lines = append(lines, fmt.Sprintf("STATE_SECTION name=%s omitted=%d watermarks=%s", section.Name(), section.OmittedRows(), watermarks))
			schema := section.Schema(nil)
			if schema == nil {
				return nil, errors.New("inspection lacks schema")
			}
			fields, keys, declared, err := rowSchemaLines(schema)
			if err != nil {
				return nil, err
			}
			lines = append(lines, declared...)
			for f := 0; f < section.FramesLength(); f++ {
				frame := new(session.StateRowFrame)
				section.Frames(frame, f)
				bytes := frame.DataBytes()
				if err := frameRoot(bytes, "NXRB"); err != nil {
					return nil, err
				}
				batch := new(session.RowBatch)
				batch.Init(bytes, flatbuffers.GetUOffsetT(bytes))
				key := ""
				if branch := batch.BranchKey(nil); branch != nil {
					rendered, err := renderCells(branch.CellsLength(), branch.Cells, keys)
					if err != nil {
						return nil, err
					}
					key = rendered
				}
				for r := 0; r < batch.RowsLength(); r++ {
					row := new(session.Row)
					batch.Rows(row, r)
					rendered, err := renderCells(row.CellsLength(), row.Cells, fields)
					if err != nil {
						return nil, err
					}
					lines = append(lines, "ROW ["+key+"] "+rendered)
				}
			}
		}
	}
	return lines, nil
}

func entityLabelOwner(value *session.EntityLabelsInspection) (domain, kind, name string, err error) {
	switch value.OwnerType() {
	case session.EntityLabelOwnerModelLabelOwner:
		owner := new(session.ModelLabelOwner)
		if err := union(value.Owner, owner); err != nil {
			return "", "", "", err
		}
		model := owner.Model(nil)
		if model == nil || model.Kind() == nil {
			return "", "", "", errors.New("labels lack the model identity")
		}
		return string(owner.Domain()), strings.ToLower(session.EnumNamesModelKind[*model.Kind()]), string(model.Name()), nil
	case session.EntityLabelOwnerDomainLabelOwner:
		owner := new(session.DomainLabelOwner)
		if err := union(value.Owner, owner); err != nil {
			return "", "", "", err
		}
		name := string(owner.Name())
		return name, "domain", name, nil
	case session.EntityLabelOwnerResourceLabelOwner:
		owner := new(session.ResourceLabelOwner)
		if err := union(value.Owner, owner); err != nil {
			return "", "", "", err
		}
		return string(owner.Domain()), "resource", string(owner.Name()), nil
	case session.EntityLabelOwnerUserLabelOwner:
		owner := new(session.UserLabelOwner)
		if err := union(value.Owner, owner); err != nil {
			return "", "", "", err
		}
		return "none", "user", string(owner.Name()), nil
	default:
		return "", "", "", errors.New("labels have an undeclared owner")
	}
}

func entityLabelLines(value *session.EntityLabelsInspection) ([]string, error) {
	domain, kind, name, err := entityLabelOwner(value)
	if err != nil {
		return nil, err
	}
	policy := value.Policy(nil)
	if policy == nil {
		return nil, errors.New("labels lack captured policy")
	}
	limits := policy.Limits(nil)
	if limits == nil {
		return nil, errors.New("labels lack captured limits")
	}
	lines := []string{fmt.Sprintf("ENTITY_LABELS domain=%s kind=%s name=%s policy=%d limits=%d/%d/%d/%d",
		domain, kind, name, policy.Revision(),
		limits.Count(), limits.KeyBytes(), limits.ValueBytes(), limits.Bytes())}
	switch value.ViewType() {
	case session.EntityLabelViewCommittedEntityLabels:
		view := new(session.CommittedEntityLabels)
		if err := union(value.View, view); err != nil {
			return nil, err
		}
		lines = append(lines, fmt.Sprintf("LABEL_VIEW committed revision=%d", view.Revision()))
	case session.EntityLabelViewStagedEntityLabels:
		if kind == "domain" || kind == "user" {
			return nil, errors.New("administrative labels have no staged view")
		}
		view := new(session.StagedEntityLabels)
		if err := union(value.View, view); err != nil {
			return nil, err
		}
		preview := view.Preview(nil)
		if preview == nil || preview.PlanningBasis(nil) == nil || preview.PlanningBasis(nil).BytesLength() != 32 {
			return nil, errors.New("labels lack preview identity")
		}
		lines = append(lines, fmt.Sprintf("LABEL_VIEW staged transaction=%s position=%d basis=%s",
			text(preview.TransactionId()), preview.Position(), hex.EncodeToString(preview.PlanningBasis(nil).BytesBytes())))
	default:
		return nil, errors.New("labels have an undeclared view")
	}
	for index := 0; index < value.LabelsLength(); index++ {
		entry := new(session.LabelEntry)
		if !value.Labels(entry, index) {
			return nil, errors.New("labels lack an entry")
		}
		lines = append(lines, fmt.Sprintf("LABEL key=%s value=%s", text(entry.Key()), text(entry.Value())))
	}
	return lines, nil
}

// unionRead reads the value of one union field into a table.
type unionRead = func(*flatbuffers.Table) bool

// nodeUnmeasured renders the reason a memory reading has no value for one figure.
func nodeUnmeasured(read unionRead) (string, error) {
	unmeasured := new(session.NodeUnmeasured)
	if err := union(read, unmeasured); err != nil {
		return "", err
	}
	if unmeasured.Reason() == nil {
		return "", errors.New("a missing memory figure lacks its reason")
	}
	return session.EnumNamesNodeUnmeasuredReason[*unmeasured.Reason()], nil
}

// nodeBytesMeasurement renders one figure of a memory reading, or the reason it has none.
func nodeBytesMeasurement(kind session.NodeBytesMeasurement, read unionRead) (string, error) {
	switch kind {
	case session.NodeBytesMeasurementNodeMeasuredBytes:
		measured := new(session.NodeMeasuredBytes)
		if err := union(read, measured); err != nil {
			return "", err
		}
		if measured.Bytes() == nil {
			return "", errors.New("a memory figure lacks its bytes")
		}
		return fmt.Sprintf("%d", *measured.Bytes()), nil
	case session.NodeBytesMeasurementNodeUnmeasured:
		return nodeUnmeasured(read)
	default:
		return "", fmt.Errorf("undeclared memory figure %d", kind)
	}
}

func nodeControlGroupLine(memory *session.NodeControlGroupMemory) (string, error) {
	if memory.Hierarchy() == nil {
		return "", errors.New("a control group lacks its hierarchy")
	}
	limit, err := nodeBytesMeasurement(memory.LimitType(), memory.Limit)
	if err != nil {
		return "", err
	}
	used, err := nodeBytesMeasurement(memory.UsedType(), memory.Used)
	if err != nil {
		return "", err
	}
	cache, err := nodeBytesMeasurement(memory.FileCacheType(), memory.FileCache)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("NODE_CONTROL_GROUP hierarchy=%s path=%s limit=%s used=%s file_cache=%s",
		session.EnumNamesNodeControlGroupHierarchy[*memory.Hierarchy()], text(memory.Path()), limit, used, cache), nil
}

func nodeControlGroupLines(reading *session.NodeMemoryReading) ([]string, error) {
	switch reading.ControlGroupsType() {
	case session.NodeControlGroupsMeasurementNodeControlGroups:
		groups := new(session.NodeControlGroups)
		if err := union(reading.ControlGroups, groups); err != nil {
			return nil, err
		}
		lines := []string{fmt.Sprintf("NODE_CONTROL_GROUPS %d", groups.GroupsLength())}
		for index := 0; index < groups.GroupsLength(); index++ {
			memory := new(session.NodeControlGroupMemory)
			if !groups.Groups(memory, index) {
				return nil, errors.New("a memory reading lacks a control group")
			}
			line, err := nodeControlGroupLine(memory)
			if err != nil {
				return nil, err
			}
			lines = append(lines, line)
		}
		return lines, nil
	case session.NodeControlGroupsMeasurementNodeUnmeasured:
		reason, err := nodeUnmeasured(reading.ControlGroups)
		if err != nil {
			return nil, err
		}
		return []string{"NODE_CONTROL_GROUPS " + reason}, nil
	default:
		return nil, fmt.Errorf("undeclared control groups %d", reading.ControlGroupsType())
	}
}

func nodeMemoryReadingLines(reading *session.NodeMemoryReading) ([]string, error) {
	incarnation, observedAt, dataLimit := reading.Incarnation(), reading.ObservedAt(), reading.DataLimit()
	if incarnation == nil || observedAt == nil || dataLimit == nil {
		return nil, errors.New("a memory reading lacks its run, time or limit")
	}
	available, err := nodeBytesMeasurement(reading.AvailableRamType(), reading.AvailableRam)
	if err != nil {
		return nil, err
	}
	held := reading.Held(nil)
	if held == nil || held.Total() == nil {
		return nil, errors.New("held memory lacks its total")
	}
	lines := []string{
		fmt.Sprintf("NODE_MEMORY incarnation=%d observed_at=%d data_limit=%d available_ram=%s",
			*incarnation, *observedAt, *dataLimit, available),
		fmt.Sprintf("NODE_HELD_MEMORY total=%d", *held.Total()),
	}
	for position := 0; position < held.LinesLength(); position++ {
		line := new(session.NodeHeldMemoryLine)
		if !held.Lines(line, position) || line.Holder() == nil || line.Bytes() == nil {
			return nil, errors.New("a held memory line lacks its holder or bytes")
		}
		lines = append(lines, fmt.Sprintf("NODE_HELD_LINE holder=%s bytes=%d",
			session.EnumNamesNodeHeldMemoryHolder[*line.Holder()], *line.Bytes()))
	}
	groups, err := nodeControlGroupLines(reading)
	if err != nil {
		return nil, err
	}
	return append(lines, groups...), nil
}

func nodeMemoryLines(row *session.NodeInspectionRow) ([]string, error) {
	switch row.MemoryType() {
	case session.NodeMemoryNONE:
		return nil, nil
	case session.NodeMemoryNodeMemoryReading:
		reading := new(session.NodeMemoryReading)
		if err := union(row.Memory, reading); err != nil {
			return nil, err
		}
		return nodeMemoryReadingLines(reading)
	case session.NodeMemoryNodeMemoryUnavailable:
		unavailable := new(session.NodeMemoryUnavailable)
		if err := union(row.Memory, unavailable); err != nil {
			return nil, err
		}
		return []string{"NODE_MEMORY unavailable=" + text(unavailable.Reason())}, nil
	default:
		return nil, fmt.Errorf("undeclared node memory %d", row.MemoryType())
	}
}

// nodeUndetected renders the reason a detected property holds no value.
func nodeUndetected(read unionRead) (string, error) {
	undetected := new(session.NodeUndetected)
	if err := union(read, undetected); err != nil {
		return "", err
	}
	if undetected.Reason() == nil {
		return "", errors.New("an undetected property lacks its reason")
	}
	return session.EnumNamesNodeUndetectedReason[*undetected.Reason()], nil
}

func nodeTextDetection(kind session.NodeTextDetection, read unionRead) (string, error) {
	switch kind {
	case session.NodeTextDetectionNodeDetectedText:
		detected := new(session.NodeDetectedText)
		if err := union(read, detected); err != nil {
			return "", err
		}
		return text(detected.Value()), nil
	case session.NodeTextDetectionNodeUndetected:
		return nodeUndetected(read)
	default:
		return "", fmt.Errorf("undeclared text detection %d", kind)
	}
}

func nodeBytesDetection(kind session.NodeBytesDetection, read unionRead) (string, error) {
	switch kind {
	case session.NodeBytesDetectionNodeDetectedBytes:
		detected := new(session.NodeDetectedBytes)
		if err := union(read, detected); err != nil {
			return "", err
		}
		if detected.Bytes() == nil {
			return "", errors.New("a detected size lacks its bytes")
		}
		return fmt.Sprintf("%d", *detected.Bytes()), nil
	case session.NodeBytesDetectionNodeUndetected:
		return nodeUndetected(read)
	default:
		return "", fmt.Errorf("undeclared bytes detection %d", kind)
	}
}

func nodeGpuInstanceDetection(partition *session.NodeGpuPartition) (string, error) {
	switch partition.InstanceType() {
	case session.NodeGpuInstanceDetectionNodeDetectedGpuInstance:
		detected := new(session.NodeDetectedGpuInstance)
		if err := union(partition.Instance, detected); err != nil {
			return "", err
		}
		if detected.Number() == nil {
			return "", errors.New("a GPU instance lacks its number")
		}
		return fmt.Sprintf("%d", *detected.Number()), nil
	case session.NodeGpuInstanceDetectionNodeUndetected:
		return nodeUndetected(partition.Instance)
	default:
		return "", fmt.Errorf("undeclared GPU instance %d", partition.InstanceType())
	}
}

func nodeGpuPartitionLine(partition *session.NodeGpuPartition) (string, error) {
	uuid, err := nodeTextDetection(partition.UuidType(), partition.Uuid)
	if err != nil {
		return "", err
	}
	instance, err := nodeGpuInstanceDetection(partition)
	if err != nil {
		return "", err
	}
	memory, err := nodeBytesDetection(partition.MemoryType(), partition.Memory)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("NODE_GPU_PARTITION uuid=%s instance=%s memory=%s", uuid, instance, memory), nil
}

func nodePartitionedGpuLines(uuid string, memory *session.NodePartitionedGpuMemory) ([]string, error) {
	bytes, err := nodeBytesDetection(memory.BytesType(), memory.Bytes)
	if err != nil {
		return nil, err
	}
	switch memory.PartitionsType() {
	case session.NodeGpuPartitionsDetectionNodeGpuPartitions:
		partitions := new(session.NodeGpuPartitions)
		if err := union(memory.Partitions, partitions); err != nil {
			return nil, err
		}
		lines := []string{fmt.Sprintf("NODE_GPU uuid=%s partitioned=%s partitions=%d",
			uuid, bytes, partitions.PartitionsLength())}
		for index := 0; index < partitions.PartitionsLength(); index++ {
			partition := new(session.NodeGpuPartition)
			if !partitions.Partitions(partition, index) {
				return nil, errors.New("a GPU lacks a partition")
			}
			line, err := nodeGpuPartitionLine(partition)
			if err != nil {
				return nil, err
			}
			lines = append(lines, line)
		}
		return lines, nil
	case session.NodeGpuPartitionsDetectionNodeUndetected:
		reason, err := nodeUndetected(memory.Partitions)
		if err != nil {
			return nil, err
		}
		return []string{fmt.Sprintf("NODE_GPU uuid=%s partitioned=%s partitions=%s", uuid, bytes, reason)}, nil
	default:
		return nil, fmt.Errorf("undeclared GPU partitions %d", memory.PartitionsType())
	}
}

func nodeGpuDeviceLines(device *session.NodeGpuDevice) ([]string, error) {
	uuid, err := nodeTextDetection(device.UuidType(), device.Uuid)
	if err != nil {
		return nil, err
	}
	switch device.MemoryType() {
	case session.NodeGpuMemoryNodeDedicatedGpuMemory:
		memory := new(session.NodeDedicatedGpuMemory)
		if err := union(device.Memory, memory); err != nil {
			return nil, err
		}
		bytes, err := nodeBytesDetection(memory.BytesType(), memory.Bytes)
		if err != nil {
			return nil, err
		}
		return []string{fmt.Sprintf("NODE_GPU uuid=%s dedicated=%s", uuid, bytes)}, nil
	case session.NodeGpuMemoryNodePartitionedGpuMemory:
		memory := new(session.NodePartitionedGpuMemory)
		if err := union(device.Memory, memory); err != nil {
			return nil, err
		}
		return nodePartitionedGpuLines(uuid, memory)
	case session.NodeGpuMemoryNodeHostRamGpuMemory:
		return []string{fmt.Sprintf("NODE_GPU uuid=%s host_ram", uuid)}, nil
	default:
		return nil, fmt.Errorf("undeclared GPU memory %d", device.MemoryType())
	}
}

func nodeGpuLines(properties *session.NodeDetectedProperties) ([]string, error) {
	switch properties.GpusType() {
	case session.NodeGpuInventoryNodeGpuDevices:
	case session.NodeGpuInventoryNodeNoGpuDevice, session.NodeGpuInventoryNodeUndetected:
		return nil, nil
	default:
		return nil, fmt.Errorf("undeclared GPU inventory %d", properties.GpusType())
	}
	inventory := new(session.NodeGpuDevices)
	if err := union(properties.Gpus, inventory); err != nil {
		return nil, err
	}
	var lines []string
	for index := 0; index < inventory.DevicesLength(); index++ {
		device := new(session.NodeGpuDevice)
		if !inventory.Devices(device, index) {
			return nil, errors.New("a GPU inventory lacks a device")
		}
		rendered, err := nodeGpuDeviceLines(device)
		if err != nil {
			return nil, err
		}
		lines = append(lines, rendered...)
	}
	return lines, nil
}

func nodeInspectionLines(value *session.NodeInspection) ([]string, error) {
	var lines []string
	for index := 0; index < value.NodesLength(); index++ {
		row := new(session.NodeInspectionRow)
		if !value.Nodes(row, index) {
			return nil, errors.New("node inspection lacks a row")
		}
		live, voter, cordoned, terminating := row.Live(), row.Voter(), row.Cordoned(), row.Terminating()
		if live == nil || voter == nil || cordoned == nil || terminating == nil {
			return nil, errors.New("node inspection lacks membership flags")
		}
		lines = append(lines, fmt.Sprintf("NODE name=%s live=%t voter=%t cordoned=%t terminating=%t",
			row.Name(), *live, *voter, *cordoned, *terminating))
		if lost := row.Lost(nil); lost != nil {
			incarnation, since, term := lost.Incarnation(), lost.Since(), lost.Term()
			if incarnation == nil || since == nil || term == nil {
				return nil, errors.New("node loss lacks its run, time or term")
			}
			lines = append(lines, fmt.Sprintf("NODE_LOSS incarnation=%d since=%d term=%d", *incarnation, *since, *term))
		}
		memory, err := nodeMemoryLines(row)
		if err != nil {
			return nil, err
		}
		lines = append(lines, memory...)
		record := row.Record(nil)
		if record == nil {
			lines = append(lines, "NODE_RECORD none")
			continue
		}
		properties := record.Properties(nil)
		if properties == nil || record.Revision() == nil || record.Incarnation() == nil {
			return nil, errors.New("node inspection lacks committed facts")
		}
		lines = append(lines, fmt.Sprintf("NODE_RECORD revision=%d incarnation=%d cpu_count=%s memory_limit=%s host_memory=%s architecture=%s",
			*record.Revision(), *record.Incarnation(), optionalNumber(record.CpuCount()), optionalNumber(record.MemoryLimit()),
			optionalNumber(record.HostMemory()), text(properties.Architecture())))
		gpus, err := nodeGpuLines(properties)
		if err != nil {
			return nil, err
		}
		lines = append(lines, gpus...)
		for index := 0; index < record.TagsLength(); index++ {
			entry := new(session.NodeTagEntry)
			if !record.Tags(entry, index) {
				return nil, errors.New("node inspection lacks a tag entry")
			}
			lines = append(lines, fmt.Sprintf("NODE_TAG key=%s value=%s", text(entry.Key()), text(entry.Value())))
		}
	}
	return lines, nil
}

func userInspectionLines(value *session.UserInspection) ([]string, error) {
	switch value.BodyType() {
	case session.UserInspectionBodyUserDirectoryPage:
		page := new(session.UserDirectoryPage)
		if err := union(value.Body, page); err != nil {
			return nil, err
		}
		nextAfter := "none"
		if cursor := page.NextAfter(); len(cursor) > 0 {
			nextAfter = string(cursor)
		}
		lines := []string{fmt.Sprintf("USER_DIRECTORY revision=%d next_after=%s", page.Revision(), nextAfter)}
		for index := 0; index < page.UsersLength(); index++ {
			entry := new(session.UserDirectoryEntry)
			if !page.Users(entry, index) || entry.Status() == nil {
				return nil, errors.New("user directory entry lacks its status")
			}
			lines = append(lines, fmt.Sprintf("USER_ENTRY name=%s status=%s",
				string(entry.Name()), session.EnumNamesUserAccessStatus[*entry.Status()]))
		}
		return lines, nil
	case session.UserInspectionBodyCurrentUserInspection:
		current := new(session.CurrentUserInspection)
		if err := union(value.Body, current); err != nil {
			return nil, err
		}
		return []string{fmt.Sprintf("USER_CURRENT current_user=%s", string(current.CurrentUser()))}, nil
	case session.UserInspectionBodyUserDescription:
		description := new(session.UserDescription)
		if err := union(value.Body, description); err != nil {
			return nil, err
		}
		if description.Status() == nil {
			return nil, errors.New("user description lacks status")
		}
		policy := description.Policy(nil)
		if policy == nil || policy.Limits(nil) == nil {
			return nil, errors.New("user description lacks captured policy")
		}
		limits := policy.Limits(nil)
		lines := []string{fmt.Sprintf("USER_DESCRIPTION name=%s status=%s revision=%d policy=%d limits=%d/%d/%d/%d",
			string(description.Name()), session.EnumNamesUserAccessStatus[*description.Status()],
			description.Revision(), policy.Revision(),
			limits.Count(), limits.KeyBytes(), limits.ValueBytes(), limits.Bytes())}
		for index := 0; index < description.LabelsLength(); index++ {
			entry := new(session.LabelEntry)
			if !description.Labels(entry, index) {
				return nil, errors.New("user description lacks a label entry")
			}
			lines = append(lines, fmt.Sprintf("USER_LABEL key=%s value=%s", text(entry.Key()), text(entry.Value())))
		}
		return lines, nil
	case session.UserInspectionBodyUserCreateDeclaration:
		created := new(session.UserCreateDeclaration)
		if err := union(value.Body, created); err != nil {
			return nil, err
		}
		if created.Status() == nil {
			return nil, errors.New("user create declaration lacks status")
		}
		policy := created.Policy(nil)
		if policy == nil || policy.Limits(nil) == nil {
			return nil, errors.New("user create declaration lacks captured policy")
		}
		limits := policy.Limits(nil)
		lines := []string{fmt.Sprintf("USER_CREATE_DECLARATION name=%s status=%s revision=%d policy=%d limits=%d/%d/%d/%d declaration=%s",
			string(created.Name()), session.EnumNamesUserAccessStatus[*created.Status()],
			created.Revision(), policy.Revision(),
			limits.Count(), limits.KeyBytes(), limits.ValueBytes(), limits.Bytes(),
			text(created.Declaration()))}
		for index := 0; index < created.LabelsLength(); index++ {
			entry := new(session.LabelEntry)
			if !created.Labels(entry, index) {
				return nil, errors.New("user create declaration lacks a label entry")
			}
			lines = append(lines, fmt.Sprintf("USER_LABEL key=%s value=%s", text(entry.Key()), text(entry.Value())))
		}
		return lines, nil
	case session.UserInspectionBodyUserInspectionRefused:
		refused := new(session.UserInspectionRefused)
		if err := union(value.Body, refused); err != nil {
			return nil, err
		}
		if refused.Reason() == nil {
			return nil, errors.New("user refusal lacks reason")
		}
		detail := "none"
		if raw := refused.Detail(); raw != nil {
			detail = text(raw)
		}
		return []string{fmt.Sprintf("USER_REFUSED reason=%s detail=%s",
			session.EnumNamesUserInspectionRefusal[*refused.Reason()], detail)}, nil
	default:
		return nil, fmt.Errorf("undeclared user inspection body %d", value.BodyType())
	}
}
