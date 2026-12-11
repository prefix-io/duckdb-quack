// Linux warehouse probe. From the repository root:
// c++ -std=c++11 -O2 -pthread -rdynamic -Isrc/include test/terminate_test.cpp -o /tmp/quack-terminate-test
// /tmp/quack-terminate-test
#ifdef NDEBUG
#error "Build this standalone probe with assertions enabled"
#endif

#include "quack_terminate.hpp"

#include <cassert>
#include <csignal>
#include <cstdlib>
#include <stdexcept>
#include <string>
#include <sys/resource.h>
#include <sys/wait.h>
#include <thread>

using duckdb::QuackTerminateTrace;

void ThrowOnWorker() {
	throw std::runtime_error("synthetic pin failure");
}

static void CustomHandler() {
	std::abort();
}

int main() {
	const auto original = std::get_terminate();
	assert(original == __gnu_cxx::__verbose_terminate_handler);
	{
		QuackTerminateTrace first;
		const auto tracing = std::get_terminate();
		assert(tracing != original);
		{
			QuackTerminateTrace second;
			assert(std::get_terminate() == tracing);
		}
		assert(std::get_terminate() == tracing);
	}
	assert(std::get_terminate() == original);
	std::set_terminate(CustomHandler);
	{
		QuackTerminateTrace listener;
		assert(std::get_terminate() == CustomHandler);
	}
	assert(std::get_terminate() == CustomHandler);
	std::set_terminate(original);
	{
		QuackTerminateTrace listener;
		std::set_terminate(CustomHandler);
	}
	assert(std::get_terminate() == CustomHandler);
	std::set_terminate(original);

	int fds[2];
	assert(pipe(fds) == 0);
	const auto child = fork();
	assert(child >= 0);
	if (child == 0) {
		const rlimit disabled = {0, 0};
		assert(setrlimit(RLIMIT_CORE, &disabled) == 0);
		close(fds[0]);
		assert(dup2(fds[1], STDERR_FILENO) == STDERR_FILENO);
		close(fds[1]);
		QuackTerminateTrace listener;
		std::thread worker(ThrowOnWorker);
		worker.join();
		_exit(1);
	}

	close(fds[1]);
	std::string output;
	char buffer[1024];
	ssize_t size;
	while ((size = read(fds[0], buffer, sizeof(buffer))) > 0) {
		output.append(buffer, size);
	}
	assert(size == 0);
	close(fds[0]);
	int status;
	assert(waitpid(child, &status, 0) == child);
	assert(WIFSIGNALED(status) && WTERMSIG(status) == SIGABRT);
	assert(output.find("Quack terminate: native backtrace") != std::string::npos);
	assert(output.find("ThrowOnWorker") != std::string::npos);
	assert(output.find("std::runtime_error") != std::string::npos);
	assert(output.find("synthetic pin failure") != std::string::npos);
}
