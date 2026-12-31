package main

import (
	"errors"
	"fmt"
	"strings"

	session "nervix.dev/conformance/nervix/session"
)

// domainMemoryLines renders what is planned for a domain's graph and what each of its servers holds
// for it.
func domainMemoryLines(memory *session.DomainMemory) ([]string, error) {
	lines := []string{fmt.Sprintf("DOMAIN_MEMORY plans=%d crowded=%d branches=%d servers=%d",
		memory.PlansLength(), memory.CrowdedLength(), memory.BranchesLength(), memory.ServersLength())}
	for index := 0; index < memory.PlansLength(); index++ {
		plan := new(session.NodeMemoryPlan)
		if !memory.Plans(plan, index) {
			return nil, errors.New("a memory plan is missing")
		}
		planned, err := memoryPlanLine(plan)
		if err != nil {
			return nil, err
		}
		lines = append(lines, planned)
	}
	for index := 0; index < memory.CrowdedLength(); index++ {
		crowded := new(session.CrowdedParametrizer)
		if !memory.Crowded(crowded, index) {
			return nil, errors.New("a crowded parametrizer is missing")
		}
		lines = append(lines, crowdedParametrizerLine(crowded))
	}
	for index := 0; index < memory.BranchesLength(); index++ {
		branches := new(session.LiveBranches)
		if !memory.Branches(branches, index) {
			return nil, errors.New("the branches of a parametrizer are missing")
		}
		live, err := liveBranchesLines(branches)
		if err != nil {
			return nil, err
		}
		lines = append(lines, live...)
	}
	for index := 0; index < memory.ServersLength(); index++ {
		server := new(session.DomainMemoryOnServer)
		if !memory.Servers(server, index) {
			return nil, errors.New("a server's memory is missing")
		}
		held, err := domainMemoryOnServerLines(server)
		if err != nil {
			return nil, err
		}
		lines = append(lines, held...)
	}
	return lines, nil
}

// memoryPlanLine renders what a graph node asks for, and in how many parts its plan comes.
func memoryPlanLine(plan *session.NodeMemoryPlan) (string, error) {
	entity, err := entityText(plan.Node(nil))
	if err != nil {
		return "", err
	}
	request := "none"
	if bytes := plan.Request(); bytes != nil {
		request = fmt.Sprintf("%d", *bytes)
	}
	parametrizers := make([]string, plan.CopiesForBranchesOfLength())
	for index := range parametrizers {
		parametrizers[index] = string(plan.CopiesForBranchesOf(index))
	}
	return fmt.Sprintf("MEMORY_PLAN entity=%s request=%s copies_for_branches_of=[%s] outside_branches=%t holdings=%d",
		entity, request, strings.Join(parametrizers, ","), plan.CopyOutsideBranches(), plan.HoldingsLength()), nil
}

func liveBranchesLines(branches *session.LiveBranches) ([]string, error) {
	head := fmt.Sprintf("LIVE_BRANCHES parametrizer=%s max_branches=%d",
		branches.Parametrizer(), branches.MaxBranches())
	switch branches.CountType() {
	case session.LiveBranchCountNoBranchRuns:
		return []string{head + " stopped"}, nil
	case session.LiveBranchCountCountedBranches:
		counted := new(session.CountedBranches)
		if err := union(branches.Count, counted); err != nil {
			return nil, err
		}
		lines := []string{fmt.Sprintf("%s counted=%d", head, counted.Counted())}
		for index := 0; index < counted.UncountedLength(); index++ {
			uncounted := new(session.UncountedPartitions)
			if !counted.Uncounted(uncounted, index) {
				return nil, errors.New("partitions nobody counted are missing")
			}
			because, err := uncountedReason(uncounted)
			if err != nil {
				return nil, err
			}
			lines = append(lines, fmt.Sprintf("UNCOUNTED_PARTITIONS partitions=%d %s", uncounted.Partitions(), because))
		}
		return lines, nil
	default:
		return nil, fmt.Errorf("undeclared branch count %d", branches.CountType())
	}
}

// uncountedReason renders why nobody counted the branches of a partition.
func uncountedReason(uncounted *session.UncountedPartitions) (string, error) {
	switch uncounted.BecauseType() {
	case session.UncountedReasonPartitionWithoutServer:
		return "without_server", nil
	case session.UncountedReasonPartitionUnanswered:
		unanswered := new(session.PartitionUnanswered)
		if err := union(uncounted.Because, unanswered); err != nil {
			return "", err
		}
		return fmt.Sprintf("unanswered server=%s reason=%s", unanswered.Server(), text(unanswered.Reason())), nil
	case session.UncountedReasonPartitionNotInstalled:
		waiting := new(session.PartitionNotInstalled)
		if err := union(uncounted.Because, waiting); err != nil {
			return "", err
		}
		return fmt.Sprintf("not_installed server=%s", waiting.Server()), nil
	default:
		return "", fmt.Errorf("undeclared reason of uncounted partitions %d", uncounted.BecauseType())
	}
}

func domainMemoryOnServerLines(server *session.DomainMemoryOnServer) ([]string, error) {
	head := fmt.Sprintf("DOMAIN_ON_SERVER server=%s", server.Server())
	switch server.MemoryType() {
	case session.ServerDomainMemoryDomainHoldingsUnavailable:
		unavailable := new(session.DomainHoldingsUnavailable)
		if err := union(server.Memory, unavailable); err != nil {
			return nil, err
		}
		replicas := make([]string, unavailable.ReplicasLength())
		for index := range replicas {
			replica := new(session.NodeRef)
			if !unavailable.Replicas(replica, index) {
				return nil, errors.New("a replica of a server without an answer is missing")
			}
			entity, err := entityText(replica)
			if err != nil {
				return nil, err
			}
			replicas[index] = entity
		}
		return []string{fmt.Sprintf("%s unavailable=%s replicas=[%s]",
			head, text(unavailable.Reason()), strings.Join(replicas, ","))}, nil
	case session.ServerDomainMemoryDomainHoldings:
		holdings := new(session.DomainHoldings)
		if err := union(server.Memory, holdings); err != nil {
			return nil, err
		}
		reading := holdings.Node(nil)
		if reading == nil {
			return nil, errors.New("a server that answered lacks its reading")
		}
		read, err := nodeMemoryReadingLines(reading)
		if err != nil {
			return nil, err
		}
		held, err := domainHoldingsLines(holdings)
		if err != nil {
			return nil, err
		}
		return append(append([]string{head}, read...), held...), nil
	default:
		return nil, fmt.Errorf("undeclared answer of a server %d", server.MemoryType())
	}
}

func domainHoldingsLines(holdings *session.DomainHoldings) ([]string, error) {
	var lines []string
	for index := 0; index < holdings.MemoriesLength(); index++ {
		held := new(session.PhysicalHoldings)
		if !holdings.Memories(held, index) || held.Measured(nil) == nil {
			return nil, errors.New("a physical memory lacks what is held in it")
		}
		memory, err := physicalMemoryText(held.MemoryType(), held.Memory)
		if err != nil {
			return nil, err
		}
		measured := held.Measured(nil)
		lines = append(lines, fmt.Sprintf("DOMAIN_HOLDS memory=%s known=%d at_least=%t",
			memory, measured.KnownBytes(), measured.AtLeast()))
	}
	for index := 0; index < holdings.NodesLength(); index++ {
		held := new(session.GraphNodeHoldings)
		if !holdings.Nodes(held, index) {
			return nil, errors.New("a graph node's memory is missing")
		}
		node, err := graphNodeHoldingsLines(held)
		if err != nil {
			return nil, err
		}
		lines = append(lines, node...)
	}
	return lines, nil
}

func graphNodeHoldingsLines(held *session.GraphNodeHoldings) ([]string, error) {
	entity, err := entityText(held.Node(nil))
	if err != nil {
		return nil, err
	}
	memory, err := physicalMemoryText(held.MemoryType(), held.Memory)
	if err != nil {
		return nil, err
	}
	lines := []string{fmt.Sprintf("GRAPH_NODE_HOLDS entity=%s memory=%s own=%d shared=%d",
		entity, memory, held.OwnBytes(), held.SharedBytes())}
	for index := 0; index < held.LimitedLength(); index++ {
		limited := new(session.LimitedUse)
		if !held.Limited(limited, index) || limited.Resource() == nil {
			return nil, errors.New("the use of a limit lacks its resource")
		}
		lines = append(lines, fmt.Sprintf("LIMITED_USE resource=%s limit=%d copies=%d used=%d fullest=%d",
			session.EnumNamesLimitedResource[*limited.Resource()], limited.LimitBytes(), limited.Copies(),
			limited.UsedBytes(), limited.FullestBytes()))
	}
	for index := 0; index < held.BuffersLength(); index++ {
		buffer := new(session.ConnectorBuffer)
		if !held.Buffers(buffer, index) {
			return nil, errors.New("a connector's buffer is missing")
		}
		bufferLines, err := connectorBufferLines(buffer)
		if err != nil {
			return nil, err
		}
		lines = append(lines, bufferLines...)
	}
	return lines, nil
}

func connectorBufferLines(buffer *session.ConnectorBuffer) ([]string, error) {
	head := fmt.Sprintf("CONNECTOR_BUFFER connector=%s entity=%s buffer=%s",
		text(buffer.Connector()), text(buffer.Entity()), text(buffer.Buffer()))
	var accounting string
	switch buffer.MeasurementType() {
	case session.BufferMeasurementMeasuredBuffer:
		measured := new(session.MeasuredBuffer)
		if err := union(buffer.Measurement, measured); err != nil {
			return nil, err
		}
		accounting = fmt.Sprintf("Measured bytes=%d", measured.Bytes())
	case session.BufferMeasurementUnmeasuredBuffer:
		unmeasured := new(session.UnmeasuredBuffer)
		if err := union(buffer.Measurement, unmeasured); err != nil {
			return nil, err
		}
		if unmeasured.Kind() == nil {
			return nil, errors.New("an unmeasured buffer lacks its accounting kind")
		}
		accounting = session.EnumNamesUnmeasuredBufferKind[*unmeasured.Kind()]
	default:
		return nil, fmt.Errorf("undeclared measurement of a buffer %d", buffer.MeasurementType())
	}
	if buffer.Owner() == nil {
		return nil, errors.New("a connector buffer lacks its owner")
	}
	count, client := "none", "none"
	if observed := buffer.OwnerCount(); observed != nil {
		count = fmt.Sprint(*observed)
	}
	if shared := buffer.SharedClient(); shared != nil {
		client = text(shared)
	}
	lines := []string{fmt.Sprintf("%s accounting=%s bound=%s owner=%s count=%s client=%s",
		head, accounting, text(buffer.Bound()), session.EnumNamesBufferOwner[*buffer.Owner()], count, client)}
	for index := 0; index < buffer.LimitsLength(); index++ {
		limit := new(session.BufferLimit)
		if !buffer.Limits(limit, index) || limit.Unit() == nil || limit.Scope() == nil {
			return nil, errors.New("a buffer limit lacks its unit or scope")
		}
		lines = append(lines, fmt.Sprintf("BUFFER_LIMIT amount=%d unit=%s scope=%s",
			limit.Amount(), session.EnumNamesBufferLimitUnit[*limit.Unit()], session.EnumNamesBufferLimitScope[*limit.Scope()]))
	}
	return lines, nil
}

func physicalMemoryText(kind session.PhysicalMemory, read unionRead) (string, error) {
	switch kind {
	case session.PhysicalMemoryServerRam:
		return "server_ram", nil
	case session.PhysicalMemoryWholeGpuMemory:
		gpu := new(session.WholeGpuMemory)
		if err := union(read, gpu); err != nil {
			return "", err
		}
		return fmt.Sprintf("gpu:%s", gpu.Gpu()), nil
	case session.PhysicalMemoryGpuInstanceMemory:
		instance := new(session.GpuInstanceMemory)
		if err := union(read, instance); err != nil {
			return "", err
		}
		return fmt.Sprintf("gpu_instance:%s:%d", instance.Gpu(), instance.Instance()), nil
	default:
		return "", fmt.Errorf("undeclared physical memory %d", kind)
	}
}
