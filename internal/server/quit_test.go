package server

import (
	"bufio"
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/mnorrsken/postkeys/internal/handler"
)

func TestQuitFlushesReplyThenClosesConnection(t *testing.T) {
	cases := []struct {
		name, password string
		authenticate   bool
	}{
		{name: "no-auth"},
		{name: "unauthenticated", password: "required"},
		{name: "authenticated", password: "required", authenticate: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			serverSide, clientSide := net.Pipe()
			defer clientSide.Close()
			s := New("", handler.New(nil, tc.password))
			s.wg.Add(1)
			go s.handleConnection(context.Background(), serverSide)
			_ = clientSide.SetDeadline(time.Now().Add(2 * time.Second))
			reader := bufio.NewReader(clientSide)
			if tc.authenticate {
				go func() { _, _ = io.WriteString(clientSide, "*2\r\n$4\r\nAUTH\r\n$8\r\nrequired\r\n") }()
				line, err := reader.ReadString('\n')
				if err != nil || line != "+OK\r\n" {
					t.Fatalf("AUTH response = %q, %v", line, err)
				}
			}
			go func() { _, _ = io.WriteString(clientSide, "*1\r\n$4\r\nQUIT\r\n*1\r\n$4\r\nPING\r\n") }()
			line, err := reader.ReadString('\n')
			if err != nil || line != "+OK\r\n" {
				t.Fatalf("QUIT response = %q, %v", line, err)
			}
			if _, err := reader.ReadByte(); err != io.EOF {
				t.Fatalf("expected EOF after QUIT, got %v", err)
			}
			s.wg.Wait()
		})
	}
}
