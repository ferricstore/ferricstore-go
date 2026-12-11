package ferricstore

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"testing"
	"time"
)

type scriptedNativeServer struct {
	addr  string
	errCh chan error
}

// startScriptedNativeServer answers the connection handshake with hello and
// then hands the connection to script.
func startScriptedNativeServer(
	t *testing.T,
	hello map[string]any,
	script func(reader *bufio.Reader, writer *bufio.Writer, conn net.Conn) error,
) scriptedNativeServer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	errCh := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			errCh <- err
			return
		}
		defer func() { _ = conn.Close() }()
		reader := bufio.NewReader(conn)
		writer := bufio.NewWriter(conn)
		frame, err := readNativeRequestFrame(reader)
		if err != nil {
			errCh <- err
			return
		}
		if frame.opcode == nativeOpOptions {
			if err := writeNativeTestResponse(writer, frame, nativeStatusOK, map[string]any{}); err != nil {
				errCh <- err
				return
			}
			if frame, err = readNativeRequestFrame(reader); err != nil {
				errCh <- err
				return
			}
		}
		if frame.opcode != nativeOpHello {
			errCh <- errUnexpectedFrame(frame)
			return
		}
		if err := writeNativeTestResponse(writer, frame, nativeStatusOK, hello); err != nil {
			errCh <- err
			return
		}
		errCh <- script(reader, writer, conn)
	}()
	return scriptedNativeServer{addr: listener.Addr().String(), errCh: errCh}
}

func (s scriptedNativeServer) wait(t *testing.T) {
	t.Helper()
	select {
	case err := <-s.errCh:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("scripted native server did not finish")
	}
}

func newScriptedClient(t *testing.T, addr string) *Client {
	t.Helper()
	exec := NewNativeExecutor(addr, WithNativeReconnect(0), WithNativeTimeout(2*time.Second))
	t.Cleanup(func() { _ = exec.Close() })
	return NewClientWithExecutor(exec)
}

// nativeHelloAdvertising returns the test HELLO plus the given compact codecs.
func nativeHelloAdvertising(codecs map[string]uint16) map[string]any {
	hello := nativeHelloForTest()
	responseCodecs := hello["capabilities"].(map[string]any)["response_codecs"].(map[string]any)
	table := responseCodecs["compact_response_opcodes"].(map[string]any)
	for name, opcode := range codecs {
		table[name] = []any{int64(opcode)}
	}
	return hello
}

// expectNoFurtherFrames fails when the client sends another frame within the
// quiet period.
func expectNoFurtherFrames(reader *bufio.Reader, conn net.Conn, quiet time.Duration) error {
	if err := conn.SetReadDeadline(time.Now().Add(quiet)); err != nil {
		return err
	}
	frame, err := readNativeRequestFrame(reader)
	if err == nil {
		return fmt.Errorf("client sent another frame: opcode %#x", frame.opcode)
	}
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return nil
	}
	return err
}

func writeCompactU16(buf *bytes.Buffer, value uint16) {
	_ = binary.Write(buf, binary.BigEndian, value)
}

func writeCompactU64(buf *bytes.Buffer, value uint64) {
	_ = binary.Write(buf, binary.BigEndian, value)
}

func writeCompactSideError(buf *bytes.Buffer, kind byte, status uint16, message string) {
	buf.WriteByte(kind)
	writeCompactU16(buf, status)
	writeCompactBinary(buf, []byte(message))
}

// writePushTestFrame sends an unsolicited FLOW.PUSH.BATCH frame.
func writePushTestFrame(writer *bufio.Writer, body []byte) error {
	return writeNativeRawTestResponseWithFlags(
		writer,
		nativeFrame{opcode: nativeOpFlowPushBatch},
		nativeStatusOK,
		body,
		nativeFlagCustomPayload,
	)
}

func pushJobsBody(subscriptionID uint64, jobs ...[3]string) []byte {
	var body bytes.Buffer
	body.WriteByte(nativeCompactFlowPushBatch)
	writeCompactU64(&body, subscriptionID)
	body.WriteByte(0)
	writeCompactU32(&body, uint32(len(jobs)))
	for index, job := range jobs {
		writePipelineClaimForTest(&body, job[0], job[1], job[2], int64(index+1))
	}
	return body.Bytes()
}

func pushTerminatedBody(subscriptionID uint64, status uint16, message string) []byte {
	var body bytes.Buffer
	body.WriteByte(nativeCompactFlowPushBatch)
	writeCompactU64(&body, subscriptionID)
	writeCompactSideError(&body, 1, status, message)
	return body.Bytes()
}
