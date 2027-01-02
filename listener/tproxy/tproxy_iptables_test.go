package tproxy

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/metacubex/mihomo/component/dialer"

	"github.com/stretchr/testify/require"
)

// A reload must not take the rules away when nothing about them changed: the packets of
// redirected connections would go to the destination itself meanwhile, and get a reset.
func TestTProxyIPTablesInPlace(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("linux only")
	}
	dir := t.TempDir()
	calls := filepath.Join(dir, "calls")
	missing := filepath.Join(dir, "missing")
	locked := filepath.Join(dir, "locked") // once
	for _, name := range []string{"iptables", "ip"} {
		script := "#!/bin/sh\n" +
			"echo \"" + name + " $*\" >> " + calls + "\n" +
			"[ -e " + locked + " ] && { rm " + locked + "; echo 'Another app is currently holding the xtables lock' >&2; exit 4; }\n" +
			"[ -e " + missing + " ] && case \" $* \" in *\" -C \"*) exit 1;; esac\n" +
			"case \"$*\" in\n" +
			"*'rule list') echo '32765: from all fwmark 0x2d0 lookup 720';;\n" +
			"*'route list'*) echo 'local default dev lo scope host';;\n" +
			"esac\n"
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(script), 0o755))
	}
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	oldMark := dialer.DefaultRoutingMark.Load()
	t.Cleanup(func() { dialer.DefaultRoutingMark.Store(oldMark) })
	dialer.DefaultRoutingMark.Store(2158)

	bypass := []string{"10.1.0.0/16"}
	inPlace := func() bool { return TProxyIPTablesInPlace("lo", bypass, 7893, true, 1053, 2158) }

	require.False(t, inPlace())
	require.NoError(t, SetTProxyIPTables("lo", bypass, 7893, true, 1053))
	require.NoError(t, os.Remove(calls))

	require.True(t, inPlace())
	out, err := os.ReadFile(calls)
	require.NoError(t, err)
	for _, call := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		require.True(t, strings.Contains(call, " -C ") || strings.Contains(call, " list"), call)
	}

	require.False(t, TProxyIPTablesInPlace("lo", nil, 7893, true, 1053, 2158))
	require.False(t, TProxyIPTablesInPlace("eth0", bypass, 7893, true, 1053, 2158))
	require.False(t, TProxyIPTablesInPlace("lo", bypass, 7894, true, 1053, 2158))
	require.False(t, TProxyIPTablesInPlace("lo", bypass, 7893, false, 0, 2158))
	require.False(t, TProxyIPTablesInPlace("lo", bypass, 7893, true, 1054, 2158))
	require.False(t, TProxyIPTablesInPlace("lo", bypass, 7893, true, 1053, 1))

	// someone else changes other rules
	require.NoError(t, os.WriteFile(locked, nil, 0o644))
	require.True(t, inPlace())
	require.NoFileExists(t, locked)

	// removed by someone else
	require.NoError(t, os.WriteFile(missing, nil, 0o644))
	require.False(t, inPlace())
	require.NoError(t, os.Remove(missing))
	require.True(t, inPlace())

	CleanupTProxyIPTables()
	require.False(t, inPlace())
}
