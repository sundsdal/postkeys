package handler

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/mnorrsken/postkeys/internal/resp"
)

func TestTimeCommandAndLua(t *testing.T) {
	h := New(nil, "")
	before := time.Now().Unix()
	value := h.ExecuteWithOps(context.Background(), nil, "TIME", nil)
	if value.Type != resp.Array || len(value.Array) != 2 {
		t.Fatalf("unexpected TIME response: %+v", value)
	}
	seconds, err := strconv.ParseInt(value.Array[0].Bulk, 10, 64)
	if err != nil || seconds < before || seconds > time.Now().Unix() {
		t.Fatalf("invalid seconds %q", value.Array[0].Bulk)
	}
	micros, err := strconv.Atoi(value.Array[1].Bulk)
	if err != nil || micros < 0 || micros >= 1000000 {
		t.Fatalf("invalid microseconds %q", value.Array[1].Bulk)
	}
	if got := h.ExecuteWithOps(context.Background(), nil, "TIME", []resp.Value{resp.Bulk("extra")}); got.Type != resp.Error {
		t.Fatalf("TIME with argument should fail: %+v", got)
	}
	executor := &luaExecutor{h: h, ctx: context.Background()}
	result, err := executor.Execute("local t=redis.call('TIME'); return {t[1],t[2]}")
	if err != nil {
		t.Fatal(err)
	}
	if result.Type != resp.Array || len(result.Array) != 2 {
		t.Fatalf("Lua TIME response: %+v", result)
	}
}
