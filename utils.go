package dist_lock

import (
	"net"
	"runtime"
)

// GetOutboundIP 通过模拟连接外部地址来获取出站 IP
func GetOutboundIP() (net.IP, error) {
	// 尝试连接一个公共的、可靠的地址和端口 (如 Google DNS 8.8.8.8)
	// 连接成功后，net.Dial 会返回操作系统用于建立连接的本地 IP。
	conn, err := net.Dial("udp", "8.8.8.8:80")
	if err != nil {
		// 如果网络完全断开，这里可能会报错
		return nil, err
	}
	defer conn.Close()

	localAddr, ok := conn.LocalAddr().(*net.UDPAddr)
	if !ok {
		return nil, err
	}

	return localAddr.IP, nil
}

// PrintStack 打印堆栈信息
func PrintStack() {
	var buf [4096]byte
	n := runtime.Stack(buf[:], false)
	L().Infof("==> %s", string(buf[:n]))
}
