#include "etrace_verbs.h"

#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>
#include <cassert>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>

int main() {
	sockaddr_un addr{};
	addr.sun_family = AF_UNIX;
	const char* path = std::getenv("ETRACE_FACT_SOCKET");
	assert(path && std::strlen(path) < sizeof(addr.sun_path));
	std::memcpy(addr.sun_path, path, std::strlen(path) + 1);
	int fd = socket(AF_UNIX, SOCK_DGRAM | SOCK_NONBLOCK, 0);
	assert(fd >= 0 && bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0);
	auto receive = [&] {
		char buf[4096];
		auto bytes = recv(fd, buf, sizeof(buf), 0);
		assert(bytes > 0);
		return std::string(buf, bytes);
	};
	ibv_device device{};
	std::memcpy(device.name, "mlx5_0", 7);
	ibv_context provider{};
	provider.device = &device;
	provider.ops.post_send = [](ibv_qp*, ibv_send_wr* request, ibv_send_wr** bad) {
		*bad = request->next;
		return EIO;
	};
	provider.ops.poll_cq = [](ibv_cq*, int, ibv_wc* completion) {
		completion->qp_num = 9;
		completion->wr_id = 42;
		completion->status = IBV_WC_SUCCESS;
		return 1;
	};
	ibv_cq cq{};
	cq.context = &provider;
	ibv_qp qp{};
	qp.context = &provider;
	qp.qp_num = 9;
	qp.send_cq = &cq;
	std::unique_ptr<etrace_qp, decltype(&etrace_qp_close)> trace(etrace_qp_open(&qp, 1, 1), etrace_qp_close);
	assert(trace);
	ibv_send_wr first{}, second{};
	first.next = &second;
	first.wr_id = 42;
	second.wr_id = 43;
	first.send_flags = second.send_flags = IBV_SEND_SIGNALED;
	ibv_send_wr* bad = nullptr;
	assert(etrace_post_send(trace.get(), &first, &bad) == EIO && bad == &second);
	assert(receive().find("\"POST\"") != std::string::npos);
	ibv_wc completion{};
	assert(etrace_poll_send(trace.get(), 1, &completion) == 1);
	assert(receive().find("\"COMPLETION\"") != std::string::npos);
	assert(etrace_qp_dropped(trace.get()) == 0);
	assert(etrace_post_send(trace.get(), &second, &bad) == EIO && !bad);
	assert(receive().find("\"gap\"") != std::string::npos);
	assert(etrace_qp_dropped(trace.get()) == 1);
	close(fd);
}
