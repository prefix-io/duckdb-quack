#pragma once

#include <exception>

#if defined(__linux__) && defined(__GLIBC__) && defined(__GLIBCXX__)
#include <execinfo.h>
#include <mutex>
#include <unistd.h>

namespace duckdb {

// The warehouse uses glibc and libstdc++. Its default terminate handler already
// prints the active exception type and what() before aborting. Add the stack on
// that same thread, without rethrowing or formatting a second copy of the error.
class QuackTerminateTrace {
public:
	QuackTerminateTrace() {
		auto &state = Listeners();
		std::lock_guard<std::mutex> lock(state.mutex);
		if (++state.count == 1 && std::get_terminate() == __gnu_cxx::__verbose_terminate_handler) {
			std::set_terminate(Trace);
		}
	}

	~QuackTerminateTrace() {
		auto &state = Listeners();
		std::lock_guard<std::mutex> lock(state.mutex);
		if (--state.count == 0 && std::get_terminate() == Trace) {
			std::set_terminate(__gnu_cxx::__verbose_terminate_handler);
		}
	}

	QuackTerminateTrace(const QuackTerminateTrace &) = delete;
	QuackTerminateTrace &operator=(const QuackTerminateTrace &) = delete;

private:
	// std::terminate is process-wide. Leave a host's custom handler alone and
	// restore the default only when the last listener has joined its workers.
	struct State {
		std::mutex mutex;
		unsigned count = 0;
	};

	static State &Listeners() {
		static State state;
		return state;
	}

	static void Trace() noexcept {
		void *frames[64];
		const int count = backtrace(frames, 64);
		static constexpr char header[] = "Quack terminate: native backtrace\n";
		const auto written = write(STDERR_FILENO, header, sizeof(header) - 1);
		if (written > 0 && count > 0) {
			backtrace_symbols_fd(frames, count, STDERR_FILENO);
		}
		__gnu_cxx::__verbose_terminate_handler();
	}
};

} // namespace duckdb
#endif
