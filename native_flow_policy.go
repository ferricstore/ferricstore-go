package ferricstore

import (
	"errors"
	"strings"
)

func buildFlowPolicySetNative(args []any) (nativeCommand, bool, error) {
	if len(args) == 0 {
		return nativeCommand{}, true, errors.New("FLOW.POLICY.SET missing required arguments")
	}
	payload := map[string]any{"type": args[0]}
	retry := map[string]any{}
	retention := map[string]any{}
	states := map[string]any{}
	needsStructured := false

	for idx := 1; idx < len(args); {
		token := strings.ToUpper(asString(args[idx]))
		if token == "STATE" {
			if idx+1 >= len(args) {
				return nativeCommand{}, true, errors.New("FLOW.POLICY.SET state requires name")
			}
			stateName := asString(args[idx+1])
			idx += 2
			statePolicy := map[string]any{}
			stateRetry := map[string]any{}
			stateRetention := map[string]any{}
			for idx < len(args) && strings.ToUpper(asString(args[idx])) != "STATE" {
				if idx+1 >= len(args) {
					return nativeCommand{}, true, errors.New("FLOW.POLICY.SET options must be key/value pairs")
				}
				if err := putFlowPolicyOption(payload, statePolicy, stateRetry, stateRetention, args[idx], args[idx+1], true); err != nil {
					return nativeCommand{}, true, err
				}
				idx += 2
			}
			if _, hasGov := statePolicy["governance"]; hasGov {
				needsStructured = true
			}
			if len(stateRetry) > 0 {
				statePolicy["retry"] = stateRetry
			}
			if len(stateRetention) > 0 {
				statePolicy["retention"] = stateRetention
			}
			states[stateName] = statePolicy
			continue
		}

		if idx+1 >= len(args) {
			return nativeCommand{}, true, errors.New("FLOW.POLICY.SET options must be key/value pairs")
		}
		if err := putFlowPolicyOption(payload, payload, retry, retention, args[idx], args[idx+1], false); err != nil {
			return nativeCommand{}, true, err
		}
		idx += 2
	}

	_, hasArchive := payload["archive"]
	if _, hasMaxReleases := payload["max_releases"]; hasMaxReleases || hasArchive {
		needsStructured = true
	}
	if len(retention) > 0 && !needsStructured {
		// FerricStore servers older than 0.12.27 accept type-level retention only
		// in the text form; use COMMAND_EXEC unless map-only options (MaxRunning,
		// MaxReleases, or Archive) require opcode 0x021E.
		command, err := commandExecNativeCommand("FLOW.POLICY.SET", args)
		if _, cas := payload["expected_generation"]; cas {
			command.replayPolicy = nativeReplayNever
		}
		return command, true, err
	}
	if len(retention) > 0 {
		payload["retention"] = retention
	}
	if len(retry) > 0 {
		payload["retry"] = retry
	}
	if len(states) > 0 {
		payload["states"] = states
	}
	command := nativeCommand{name: "FLOW.POLICY.SET", opcode: nativeOpFlowPolicySet, laneID: 1, payload: payload}
	if hasArchive {
		command.requiredCap = nativeCapFlowArchive
	}
	if _, cas := payload["expected_generation"]; cas {
		command.replayPolicy = nativeReplayNever
	}
	return command, true, nil
}

func putFlowPolicyOption(payload, policy, retry, retention map[string]any, tokenValue, value any, stateScoped bool) error {
	token := strings.ToUpper(asString(tokenValue))
	switch token {
	case "REPLACE":
		if stateScoped {
			return errors.New("ERR flow replace is type-level only")
		}
		replace, err := nativeFlowBool(value)
		if err != nil {
			return err
		}
		payload["replace"] = replace
	case "EXPECTED_GENERATION":
		if stateScoped {
			return errors.New("ERR flow expected_generation is type-level only")
		}
		payload["expected_generation"] = value
	case "INDEXED_ATTRIBUTES":
		if stateScoped {
			return errors.New("ERR flow indexed_attributes is type-level only")
		}
		payload["indexed_attributes"] = value
	case "INDEXED_STATE_META":
		if stateScoped {
			return errors.New("ERR flow indexed_state_meta is type-level only")
		}
		payload["indexed_state_meta"] = value
	case "MAX_ACTIVE_MS":
		if stateScoped {
			return errors.New("ERR flow max_active_ms is type-level only")
		}
		payload["max_active_ms"] = value
	case "MAX_RELEASES":
		if stateScoped {
			return errors.New("ERR flow max_releases is type-level only")
		}
		payload["max_releases"] = value
	case "ARCHIVE":
		if stateScoped {
			return errors.New("ERR flow archive is type-level only")
		}
		if value == nil || strings.EqualFold(asString(value), "NONE") {
			payload["archive"] = nil
		} else {
			payload["archive"] = value
		}
	case "MODE":
		if !stateScoped {
			return errors.New("ERR flow state mode is state-level only")
		}
		mode, err := flowStateModeNativeValue(value)
		if err != nil {
			return err
		}
		policy["mode"] = mode
	case "GOVERNANCE":
		if !stateScoped {
			return errors.New("ERR flow governance is state-level only")
		}
		policy["governance"] = value
	case "RETENTION_TTL", "RETENTION_TTL_MS":
		retention["ttl_ms"] = value
	case "HISTORY_MAX_EVENTS":
		retention["history_max_events"] = value
	case "HISTORY_HOT_MAX_EVENTS":
		return errors.New("ERR flow retention history_hot_max_events is internal")
	case "MAX_RETRIES":
		retry["max_retries"] = value
	case "EXHAUSTED_TO":
		retry["exhausted_to"] = value
	case "BACKOFF":
		putFlowPolicyBackoff(retry, "kind", value)
	case "BASE_MS":
		putFlowPolicyBackoff(retry, "base_ms", value)
	case "MAX_MS":
		putFlowPolicyBackoff(retry, "max_ms", value)
	case "JITTER_PCT":
		putFlowPolicyBackoff(retry, "jitter_pct", value)
	default:
		return errors.New("ERR syntax error")
	}
	return nil
}

func flowStateModeNativeValue(value any) (string, error) {
	switch strings.ToUpper(asString(value)) {
	case string(FlowStateModeParallel):
		return "parallel", nil
	case string(FlowStateModeFIFO):
		return "fifo", nil
	default:
		return "", errors.New("ERR flow state mode must be parallel or fifo")
	}
}

func putFlowPolicyBackoff(retry map[string]any, key string, value any) {
	backoff, _ := retry["backoff"].(map[string]any)
	if backoff == nil {
		backoff = map[string]any{}
		retry["backoff"] = backoff
	}
	backoff[key] = value
}
