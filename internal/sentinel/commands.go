package sentinel

import (
	"context"
	"net"
	"strings"

	"github.com/tidwall/redcon"
)

func (s *Server) handleSentinel(ctx context.Context, conn redcon.Conn, args [][]byte) {
	if len(args) < 2 {
		conn.WriteError("ERR wrong number of arguments for 'sentinel' command")
		return
	}
	topology, err := s.provider.GetTopology(ctx)
	if err != nil {
		conn.WriteError("ERR state unavailable")
		return
	}

	subcmd := strings.ToLower(string(args[1]))
	switch subcmd {
	case "get-master-addr-by-name":
		host, port := splitAddr(topology.Master.Addr)
		conn.WriteArray(2)
		conn.WriteBulkString(host)
		conn.WriteBulkString(port)
	case "master":
		conn.WriteArray(1)
		writeNodeKV(conn, topology.ClusterName, topology.Master.Addr, topology.Master.Healthy)
	case "slaves":
		conn.WriteArray(len(topology.Replicas))
		for _, node := range topology.Replicas {
			writeNodeKV(conn, node.Name, node.Addr, node.Healthy)
		}
	case "sentinels":
		conn.WriteArray(len(topology.Sentinels))
		for _, addr := range topology.Sentinels {
			writeNodeKV(conn, "sentinel", addr, true)
		}
	default:
		conn.WriteError("ERR unsupported sentinel subcommand")
	}
}

func writeNodeKV(conn redcon.Conn, name, addr string, healthy bool) {
	host, port := splitAddr(addr)
	flag := "s_down"
	if healthy {
		flag = "master"
	}
	conn.WriteArray(8)
	conn.WriteBulkString("name")
	conn.WriteBulkString(name)
	conn.WriteBulkString("ip")
	conn.WriteBulkString(host)
	conn.WriteBulkString("port")
	conn.WriteBulkString(port)
	conn.WriteBulkString("flags")
	conn.WriteBulkString(flag)
}

func splitAddr(addr string) (string, string) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return addr, "0"
	}
	return host, port
}
