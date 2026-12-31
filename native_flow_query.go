package ferricstore

import (
	"errors"
	"fmt"
	"math"
	"strings"
)

type nativeFlowQueryShape struct {
	leadingFields  []string
	repeatedStates bool
	preferStates   bool
}

func buildFlowClaimDueAnyNative(args []any) (nativeCommand, bool, error) {
	if command, ok, err := buildFlowClaimDueNative(args); ok || err != nil {
		return command, ok, err
	}
	return buildFlowQueryNative(
		"FLOW.CLAIM_DUE", nativeOpFlowClaimDue, args,
		nativeFlowQueryShape{leadingFields: []string{"type"}, repeatedStates: true, preferStates: true},
	)
}

func buildFlowQueryNative(
	name string,
	opcode uint16,
	args []any,
	shape nativeFlowQueryShape,
) (nativeCommand, bool, error) {
	if len(args) < len(shape.leadingFields) {
		return nativeCommand{}, true, errors.New(name + " missing required arguments")
	}
	payload := make(map[string]any, len(shape.leadingFields)+len(args)/2)
	for index, field := range shape.leadingFields {
		payload[field] = args[index]
	}
	ok, err := appendFlowQueryOptions(payload, args[len(shape.leadingFields):], shape)
	if err != nil {
		return nativeCommand{}, true, err
	}
	if !ok {
		return nativeCommand{}, false, nil
	}
	var requiredCap nativeServerCapability
	if states, exists := payload["prefer_states"].([]string); exists && len(states) > 0 {
		requiredCap = nativeCapClaimStatePreference
	}
	return nativeCommand{name: name, opcode: opcode, laneID: 1, payload: payload, requiredCap: requiredCap}, true, nil
}

func appendFlowQueryOptions(payload map[string]any, args []any, shape nativeFlowQueryShape) (bool, error) {
	for index := 0; index < len(args); {
		token := strings.ToUpper(asString(args[index]))
		switch token {
		case "NOPAYLOAD":
			payload["payload"] = false
			index++
			continue
		case "PAYLOAD":
			payload["payload"] = true
			index++
			continue
		case "VALUE":
			if index+1 >= len(args) {
				return false, errors.New("FLOW read VALUE requires a name")
			}
			payload["values"] = appendNativeListValue(payload["values"], asString(args[index+1]))
			index += 2
			continue
		case "PARTITIONS", "PREFER_PARTITIONS", "PREFER_STATES":
			if token == "PREFER_STATES" && !shape.preferStates {
				return false, errors.New("FLOW.RECLAIM does not support PREFER_STATES")
			}
			if index+1 >= len(args) {
				return false, fmt.Errorf("FLOW read %s requires a count", token)
			}
			count, err := responseInt64(args[index+1], nil)
			minCount := int64(0)
			if token == "PARTITIONS" {
				minCount = 1
			}
			if err != nil || count < minCount || count > math.MaxInt32 {
				return false, fmt.Errorf("FLOW read %s has invalid count", token)
			}
			n := int(count)
			if n > len(args)-index-2 {
				return false, fmt.Errorf("FLOW read %s has invalid count", token)
			}
			items := make([]string, n)
			for item := range items {
				items[item] = asString(args[index+2+item])
			}
			switch token {
			case "PARTITIONS":
				payload["partition_keys"] = items
			case "PREFER_PARTITIONS":
				payload["prefer_partitions"] = items
			case "PREFER_STATES":
				payload["prefer_states"] = items
			}
			index += n + 2
			continue
		case "STATE":
			if shape.repeatedStates {
				if index+1 >= len(args) {
					return false, errors.New("FLOW read STATE requires a value")
				}
				payload["states"] = appendNativeListValue(payload["states"], asString(args[index+1]))
				index += 2
				continue
			}
		case "ATTRIBUTE":
			if index+2 >= len(args) {
				return false, errors.New("FLOW read ATTRIBUTE requires name and value")
			}
			putNativeMapValue(payload, "attributes", asString(args[index+1]), args[index+2])
			index += 3
			continue
		}

		if index+1 >= len(args) {
			return false, fmt.Errorf("FLOW read option %s requires a value", token)
		}
		field, ok := flowAdminNativeField(token)
		if !ok {
			return false, nil
		}
		value, ok := flowAdminNativeValue(field, args[index+1])
		if !ok {
			return false, nil
		}
		payload[field] = value
		index += 2
	}
	return true, nil
}
