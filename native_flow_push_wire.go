package ferricstore

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Compact tags for FLOW.COMPLETE_AND_CLAIM (ADR-036) and credit-based push
// delivery (ADR-037).
const (
	nativeCompactFlowCompleteAndClaimRequest = 0x9F
	nativeCompactFlowPushSubscribeRequest    = 0xA1
	nativeCompactFlowPushCreditRequest       = 0xA2
	nativeCompactFlowPushUnsubscribeRequest  = 0xA3
	nativeCompactFlowCompleteAndClaim        = 0x8A
	nativeCompactFlowPushBatch               = 0x8B

	nativeFlowPushMaxBatch   = 10_000
	nativeFlowPushMaxCredits = 100_000
)

// nativeCompactRawReply holds a compact reply whose claimed-job layout only
// the request knows.
type nativeCompactRawReply []byte

// nativeFlowCompleteAndClaimPayload is
// [0x9F][compact FLOW.COMPLETE_MANY body][compact FLOW.CLAIM_DUE body].
type nativeFlowCompleteAndClaimPayload struct {
	complete nativeFlowCompleteManyPayload
	claim    nativeFlowClaimDuePayload
}

func (p nativeFlowCompleteAndClaimPayload) encodeNativeCustomPayload(limit int) ([]byte, error) {
	complete, err := p.complete.encodeNativeCustomPayload(limit)
	if err != nil {
		return nil, err
	}
	claim, err := p.claim.encodeNativeCustomPayload(limit)
	if err != nil {
		return nil, err
	}
	if 1+len(complete)+len(claim) > limit {
		return nil, nativeEncodeLimitError{limit: limit}
	}
	body := make([]byte, 0, 1+len(complete)+len(claim))
	body = append(body, nativeCompactFlowCompleteAndClaimRequest)
	body = append(body, complete...)
	return append(body, claim...), nil
}

// nativeFlowPushSubscribePayload is
// [0xA1][subscription_id u64][initial_credits u32][max_batch u32][compact CLAIM_DUE body].
type nativeFlowPushSubscribePayload struct {
	subscriptionID uint64
	initialCredits uint32
	maxBatch       uint32
	claim          nativeFlowClaimDuePayload
}

func (p nativeFlowPushSubscribePayload) encodeNativeCustomPayload(limit int) ([]byte, error) {
	claim, err := p.claim.encodeNativeCustomPayload(limit)
	if err != nil {
		return nil, err
	}
	if 17+len(claim) > limit {
		return nil, nativeEncodeLimitError{limit: limit}
	}
	body := make([]byte, 0, 17+len(claim))
	body = append(body, nativeCompactFlowPushSubscribeRequest)
	body = binary.BigEndian.AppendUint64(body, p.subscriptionID)
	body = binary.BigEndian.AppendUint32(body, p.initialCredits)
	body = binary.BigEndian.AppendUint32(body, p.maxBatch)
	return append(body, claim...), nil
}

func nativeFlowPushCreditBody(subscriptionID uint64, credits uint32) []byte {
	body := make([]byte, 0, 13)
	body = append(body, nativeCompactFlowPushCreditRequest)
	body = binary.BigEndian.AppendUint64(body, subscriptionID)
	return binary.BigEndian.AppendUint32(body, credits)
}

func nativeFlowPushUnsubscribeBody(subscriptionID uint64) []byte {
	body := make([]byte, 0, 9)
	body = append(body, nativeCompactFlowPushUnsubscribeRequest)
	return binary.BigEndian.AppendUint64(body, subscriptionID)
}

// nativeCompleteAndClaimReply is a decoded 0x8A reply. Each side succeeds or
// fails on its own.
type nativeCompleteAndClaimReply struct {
	completeCount int
	itemErrors    map[int]string
	completeErr   error
	claimed       []ClaimedItem
	claimErr      error
}

func decodeNativeCompleteAndClaimReply(data []byte, layout nativeCompactClaimLayout) (nativeCompleteAndClaimReply, error) {
	var reply nativeCompleteAndClaimReply
	if len(data) < 2 || data[0] != nativeCompactFlowCompleteAndClaim {
		return reply, errors.New("ferricstore native compact FLOW.COMPLETE_AND_CLAIM reply is invalid")
	}
	offset := 2
	var err error
	switch data[1] {
	case 0:
		reply.completeCount, offset, err = readNativeCompactCount(data, offset, "complete acknowledgements", 0)
	case 1:
		offset, err = reply.readCompleteItems(data, offset)
	case 2:
		var sideErr NativeError
		sideErr, offset, err = readNativeCompactSideError(data, offset)
		reply.completeErr = sideErr
	default:
		err = fmt.Errorf("ferricstore native compact FLOW.COMPLETE_AND_CLAIM complete kind %d is unsupported", data[1])
	}
	if err != nil {
		return reply, err
	}
	if offset >= len(data) {
		return reply, errors.New("ferricstore native compact FLOW.COMPLETE_AND_CLAIM claim section is missing")
	}
	section, err := decodeNativeCompactClaimSection(data, offset, layout)
	reply.claimed, reply.claimErr = section.jobs, section.err
	return reply, err
}

func (r *nativeCompleteAndClaimReply) readCompleteItems(data []byte, offset int) (int, error) {
	count, offset, err := readNativeCompactCount(data, offset, "complete items", 1)
	if err != nil {
		return offset, err
	}
	r.completeCount = count
	for index := 0; index < count; index++ {
		if offset >= len(data) {
			return offset, errors.New("ferricstore native compact complete item is truncated")
		}
		status := data[offset]
		offset++
		switch status {
		case 0:
		case 1:
			message, next, err := readNativeCompactBinary(data, offset)
			if err != nil {
				return offset, err
			}
			offset = next
			if r.itemErrors == nil {
				r.itemErrors = make(map[int]string)
			}
			r.itemErrors[index] = string(message)
		default:
			return offset, fmt.Errorf("ferricstore native compact complete item status %d is unsupported", status)
		}
	}
	return offset, nil
}

// nativeCompactClaimSection is a claim side: leased jobs, or the server's
// error for that side.
type nativeCompactClaimSection struct {
	jobs []ClaimedItem
	err  error
}

// decodeNativeCompactClaimSection reads a trailing [0x00][count][jobs] or
// [0x01][status][message] section.
func decodeNativeCompactClaimSection(data []byte, offset int, layout nativeCompactClaimLayout) (nativeCompactClaimSection, error) {
	kind := data[offset]
	offset++
	switch kind {
	case 0:
		count, next, err := readNativeCompactCount(data, offset, "claimed jobs", 16)
		if err != nil {
			return nativeCompactClaimSection{}, err
		}
		jobs, ok := tryDecodeNativeCompactClaimJobsLayout(data, next, count, layout)
		if !ok {
			return nativeCompactClaimSection{}, errors.New("ferricstore native compact claimed jobs are invalid")
		}
		return nativeCompactClaimSection{jobs: jobs}, nil
	case 1:
		sideErr, next, err := readNativeCompactSideError(data, offset)
		if err != nil {
			return nativeCompactClaimSection{}, err
		}
		if next != len(data) {
			return nativeCompactClaimSection{}, errors.New("ferricstore native compact claim error has trailing bytes")
		}
		return nativeCompactClaimSection{err: sideErr}, nil
	default:
		return nativeCompactClaimSection{}, fmt.Errorf("ferricstore native compact claim kind %d is unsupported", kind)
	}
}

func readNativeCompactCount(data []byte, offset int, kind string, minBytesPerItem int) (int, int, error) {
	if len(data)-offset < 4 {
		return 0, offset, fmt.Errorf("ferricstore native compact %s count is truncated", kind)
	}
	raw := binary.BigEndian.Uint32(data[offset : offset+4])
	offset += 4
	count, err := nativeBoundedItemCount("compact "+kind, raw, len(data)-offset, minBytesPerItem)
	return count, offset, err
}

// readNativeCompactSideError reads [status u16][len u32][utf8 message].
func readNativeCompactSideError(data []byte, offset int) (NativeError, int, error) {
	if len(data)-offset < 2 {
		return NativeError{}, offset, errors.New("ferricstore native compact error status is truncated")
	}
	status := binary.BigEndian.Uint16(data[offset : offset+2])
	message, next, err := readNativeCompactBinary(data, offset+2)
	if err != nil {
		return NativeError{}, offset, err
	}
	if status == nativeStatusOK {
		status = nativeStatusError
	}
	return NativeError{Status: status, Value: string(message)}, next, nil
}

// nativeFlowPushFrame is a decoded 0x8B frame: a batch, or the end of the
// subscription.
type nativeFlowPushFrame struct {
	subscriptionID uint64
	jobs           []ClaimedItem
	terminated     error
}

func nativeFlowPushFrameSubscription(data []byte) (uint64, error) {
	if len(data) < 10 || data[0] != nativeCompactFlowPushBatch {
		return 0, errors.New("ferricstore native compact FLOW.PUSH.BATCH frame is invalid")
	}
	return binary.BigEndian.Uint64(data[1:9]), nil
}

func decodeNativeFlowPushFrame(data []byte, layout nativeCompactClaimLayout) (nativeFlowPushFrame, error) {
	id, err := nativeFlowPushFrameSubscription(data)
	if err != nil {
		return nativeFlowPushFrame{}, err
	}
	section, err := decodeNativeCompactClaimSection(data, 9, layout)
	return nativeFlowPushFrame{subscriptionID: id, jobs: section.jobs, terminated: section.err}, err
}
