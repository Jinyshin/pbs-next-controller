package cli

import (
	"fmt"
	"testing"
)

func TestFlatUIDServer(t *testing.T) {
	for _, val := range []string{"true", `"True"`, "false", "null", "1", `"yes"`, `"false"`, ""} {
		field := ""
		if val != "" {
			field = `,"flatuid":` + val
		}
		data := []byte(fmt.Sprintf(`{"Server":{"pbs":{"server_host":"Master.","server_state":"Active"%s}}}`, field))
		host, err := parseServerHost(data, true)
		if (err == nil) != (val == "true" || val == `"True"`) || (err == nil && host != "master") {
			t.Fatal(val, host, err)
		}
		if _, err := parseServerHost(data, false); err != nil {
			t.Fatal(err)
		}
	}
	for _, data := range []string{`{}`, `{"Server":{"a":{},"b":{}}}`, `{"Server":{"a":{"server_host":"master","server_state":"Down","flatuid":true}}}`} {
		if _, err := parseServerHost([]byte(data), true); err == nil {
			t.Fatal(data)
		}
	}
}
