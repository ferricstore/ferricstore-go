package ferricstore

import (
	"errors"
	"fmt"
	"math"
	"strings"
)

func buildFlowWorkerHeartbeatNative(args []any) (nativeCommand, bool, error) {
	if len(args) < 4 {
		return nativeCommand{}, true, errors.New("FLOW.WORKER_HEARTBEAT missing required arguments")
	}
	payload := map[string]any{
		"pool":   args[0],
		"worker": args[1],
	}
	hasPartitions := false
	for index := 2; index < len(args); {
		token := strings.ToUpper(asString(args[index]))
		switch token {
		case "TTL", "TTL_MS":
			if index+1 >= len(args) {
				return nativeCommand{}, true, errors.New("FLOW.WORKER_HEARTBEAT TTL requires a value")
			}
			ttlMS, err := responseInt64(args[index+1], nil)
			if err != nil {
				return nativeCommand{}, true, errors.New("FLOW.WORKER_HEARTBEAT TTL must be an integer")
			}
			payload["ttl_ms"] = ttlMS
			index += 2
		case "PARTITIONS":
			if index+1 >= len(args) {
				return nativeCommand{}, true, errors.New("FLOW.WORKER_HEARTBEAT PARTITIONS requires a count")
			}
			count, err := responseInt64(args[index+1], nil)
			if err != nil || count < 1 || count > math.MaxInt32 {
				return nativeCommand{}, true, errors.New("FLOW.WORKER_HEARTBEAT PARTITIONS has invalid count")
			}
			n := int(count)
			if n > len(args)-index-2 {
				return nativeCommand{}, true, errors.New("FLOW.WORKER_HEARTBEAT PARTITIONS has invalid count")
			}
			partitions := make([]string, n)
			for item := range partitions {
				partitions[item] = asString(args[index+2+item])
			}
			payload["partition_keys"] = partitions
			hasPartitions = true
			index += n + 2
		default:
			return nativeCommand{}, true, fmt.Errorf("FLOW.WORKER_HEARTBEAT unknown option %s", token)
		}
	}
	if !hasPartitions {
		return nativeCommand{}, true, errors.New("FLOW.WORKER_HEARTBEAT requires PARTITIONS")
	}
	return nativeCommand{
		name:        "FLOW.WORKER_HEARTBEAT",
		opcode:      nativeOpFlowWorkerHeartbeat,
		laneID:      1,
		payload:     payload,
		requiredCap: nativeCapWorkerHeartbeat,
	}, true, nil
}

func buildFlowWorkerLeaveNative(args []any) (nativeCommand, bool, error) {
	if len(args) != 2 {
		return nativeCommand{}, true, errors.New("FLOW.WORKER_LEAVE requires pool and worker")
	}
	return nativeCommand{
		name:        "FLOW.WORKER_LEAVE",
		opcode:      nativeOpFlowWorkerLeave,
		laneID:      1,
		payload:     map[string]any{"pool": args[0], "worker": args[1]},
		requiredCap: nativeCapWorkerHeartbeat,
	}, true, nil
}

func buildFlowWorkersNative(args []any) (nativeCommand, bool, error) {
	if len(args) < 1 {
		return nativeCommand{}, true, errors.New("FLOW.WORKERS requires pool")
	}
	payload := map[string]any{"pool": args[0]}
	for index := 1; index < len(args); {
		token := strings.ToUpper(asString(args[index]))
		if token != "LIMIT" || index+1 >= len(args) {
			return nativeCommand{}, true, fmt.Errorf("FLOW.WORKERS unknown or incomplete option %s", token)
		}
		limit, err := responseInt64(args[index+1], nil)
		if err != nil {
			return nativeCommand{}, true, errors.New("FLOW.WORKERS LIMIT must be an integer")
		}
		payload["limit"] = limit
		index += 2
	}
	return nativeCommand{
		name:        "FLOW.WORKERS",
		opcode:      nativeOpFlowWorkers,
		laneID:      1,
		payload:     payload,
		requiredCap: nativeCapWorkerHeartbeat,
	}, true, nil
}

func buildFlowArchiveStatusNative(args []any) (nativeCommand, bool, error) {
	payload := map[string]any{}
	for index := 0; index < len(args); {
		token := strings.ToUpper(asString(args[index]))
		if token != "OBJECTS" || index+1 >= len(args) {
			return nativeCommand{}, true, fmt.Errorf("FLOW.ARCHIVE.STATUS unknown or incomplete option %s", token)
		}
		objects, err := nativeFlowBool(args[index+1])
		if err != nil {
			return nativeCommand{}, true, err
		}
		payload["objects"] = objects
		index += 2
	}
	return nativeCommand{
		name:        "FLOW.ARCHIVE.STATUS",
		opcode:      nativeOpFlowArchiveStatus,
		laneID:      1,
		payload:     payload,
		requiredCap: nativeCapFlowArchive,
	}, true, nil
}

func buildFlowArchiveGetNative(args []any) (nativeCommand, bool, error) {
	if len(args) < 1 {
		return nativeCommand{}, true, errors.New("FLOW.ARCHIVE.GET requires id")
	}
	payload := map[string]any{"id": args[0]}
	for index := 1; index < len(args); {
		if index+1 >= len(args) {
			return nativeCommand{}, true, fmt.Errorf("FLOW.ARCHIVE.GET option %s requires a value", asString(args[index]))
		}
		token := strings.ToUpper(asString(args[index]))
		value := args[index+1]
		switch token {
		case "PARTITION":
			payload["partition_key"] = value
		case "FROM", "FROM_MS":
			n, err := responseInt64(value, nil)
			if err != nil {
				return nativeCommand{}, true, errors.New("FLOW.ARCHIVE.GET FROM must be an integer")
			}
			payload["from_ms"] = n
		case "TO", "TO_MS":
			n, err := responseInt64(value, nil)
			if err != nil {
				return nativeCommand{}, true, errors.New("FLOW.ARCHIVE.GET TO must be an integer")
			}
			payload["to_ms"] = n
		case "HISTORY":
			n, err := responseInt64(value, nil)
			if err != nil {
				return nativeCommand{}, true, errors.New("FLOW.ARCHIVE.GET HISTORY must be an integer")
			}
			payload["history"] = n
		case "MAXBYTES", "MAX_BYTES":
			n, err := responseInt64(value, nil)
			if err != nil {
				return nativeCommand{}, true, errors.New("FLOW.ARCHIVE.GET MAXBYTES must be an integer")
			}
			payload["max_bytes"] = n
		default:
			return nativeCommand{}, true, fmt.Errorf("FLOW.ARCHIVE.GET unknown option %s", token)
		}
		index += 2
	}
	return nativeCommand{
		name:        "FLOW.ARCHIVE.GET",
		opcode:      nativeOpFlowArchiveGet,
		laneID:      1,
		payload:     payload,
		requiredCap: nativeCapFlowArchive,
	}, true, nil
}

func buildFlowArchiveListNative(args []any) (nativeCommand, bool, error) {
	if len(args) < 1 {
		return nativeCommand{}, true, errors.New("FLOW.ARCHIVE.LIST requires type")
	}
	payload := map[string]any{"type": args[0]}
	for index := 1; index < len(args); {
		if index+1 >= len(args) {
			return nativeCommand{}, true, fmt.Errorf("FLOW.ARCHIVE.LIST option %s requires a value", asString(args[index]))
		}
		token := strings.ToUpper(asString(args[index]))
		value := args[index+1]
		switch token {
		case "PARTITION":
			payload["partition_key"] = value
		case "STATE":
			payload["state"] = value
		case "FROM", "FROM_MS":
			n, err := responseInt64(value, nil)
			if err != nil {
				return nativeCommand{}, true, errors.New("FLOW.ARCHIVE.LIST FROM must be an integer")
			}
			payload["from_ms"] = n
		case "TO", "TO_MS":
			n, err := responseInt64(value, nil)
			if err != nil {
				return nativeCommand{}, true, errors.New("FLOW.ARCHIVE.LIST TO must be an integer")
			}
			payload["to_ms"] = n
		case "LIMIT":
			n, err := responseInt64(value, nil)
			if err != nil {
				return nativeCommand{}, true, errors.New("FLOW.ARCHIVE.LIST LIMIT must be an integer")
			}
			payload["limit"] = n
		case "CURSOR":
			payload["cursor"] = value
		default:
			return nativeCommand{}, true, fmt.Errorf("FLOW.ARCHIVE.LIST unknown option %s", token)
		}
		index += 2
	}
	return nativeCommand{
		name:        "FLOW.ARCHIVE.LIST",
		opcode:      nativeOpFlowArchiveList,
		laneID:      1,
		payload:     payload,
		requiredCap: nativeCapFlowArchive,
	}, true, nil
}

func buildFlowArchiveRestoreNative(args []any) (nativeCommand, bool, error) {
	if len(args) < 1 {
		return nativeCommand{}, true, errors.New("FLOW.ARCHIVE.RESTORE requires id")
	}
	payload := map[string]any{"id": args[0]}
	for index := 1; index < len(args); {
		if index+1 >= len(args) {
			return nativeCommand{}, true, fmt.Errorf("FLOW.ARCHIVE.RESTORE option %s requires a value", asString(args[index]))
		}
		token := strings.ToUpper(asString(args[index]))
		value := args[index+1]
		switch token {
		case "PARTITION":
			payload["partition_key"] = value
		case "FROM", "FROM_MS":
			n, err := responseInt64(value, nil)
			if err != nil {
				return nativeCommand{}, true, errors.New("FLOW.ARCHIVE.RESTORE FROM must be an integer")
			}
			payload["from_ms"] = n
		case "TO", "TO_MS":
			n, err := responseInt64(value, nil)
			if err != nil {
				return nativeCommand{}, true, errors.New("FLOW.ARCHIVE.RESTORE TO must be an integer")
			}
			payload["to_ms"] = n
		case "RETENTION_TTL", "RETENTION_TTL_MS":
			n, err := responseInt64(value, nil)
			if err != nil {
				return nativeCommand{}, true, errors.New("FLOW.ARCHIVE.RESTORE RETENTION_TTL_MS must be an integer")
			}
			payload["retention_ttl_ms"] = n
		default:
			return nativeCommand{}, true, fmt.Errorf("FLOW.ARCHIVE.RESTORE unknown option %s", token)
		}
		index += 2
	}
	return nativeCommand{
		name:        "FLOW.ARCHIVE.RESTORE",
		opcode:      nativeOpFlowArchiveRestore,
		laneID:      1,
		payload:     payload,
		requiredCap: nativeCapFlowArchive,
	}, true, nil
}

func buildFlowArchiveEraseNative(args []any) (nativeCommand, bool, error) {
	if len(args) < 1 {
		return nativeCommand{}, true, errors.New("FLOW.ARCHIVE.ERASE requires id")
	}
	payload := map[string]any{"id": args[0]}
	for index := 1; index < len(args); {
		if index+1 >= len(args) {
			return nativeCommand{}, true, fmt.Errorf("FLOW.ARCHIVE.ERASE option %s requires a value", asString(args[index]))
		}
		token := strings.ToUpper(asString(args[index]))
		value := args[index+1]
		switch token {
		case "PARTITION":
			payload["partition_key"] = value
		case "FROM", "FROM_MS":
			n, err := responseInt64(value, nil)
			if err != nil {
				return nativeCommand{}, true, errors.New("FLOW.ARCHIVE.ERASE FROM must be an integer")
			}
			payload["from_ms"] = n
		case "TO", "TO_MS":
			n, err := responseInt64(value, nil)
			if err != nil {
				return nativeCommand{}, true, errors.New("FLOW.ARCHIVE.ERASE TO must be an integer")
			}
			payload["to_ms"] = n
		default:
			return nativeCommand{}, true, fmt.Errorf("FLOW.ARCHIVE.ERASE unknown option %s", token)
		}
		index += 2
	}
	return nativeCommand{
		name:        "FLOW.ARCHIVE.ERASE",
		opcode:      nativeOpFlowArchiveErase,
		laneID:      1,
		payload:     payload,
		requiredCap: nativeCapFlowArchive,
	}, true, nil
}
