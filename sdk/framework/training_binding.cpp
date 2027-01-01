// SPDX-License-Identifier: Apache-2.0
#define Py_LIMITED_API 0x030A0000
#define PY_SSIZE_T_CLEAN
#include <Python.h>

#include <unistd.h>
#include <array>
#include <memory>
#include <new>
#include <utility>
#include "training.h"

namespace {
constexpr char kStream[] = "etrace.training.v1";

struct Session {
	void* stream = nullptr;
	pid_t owner = getpid();

	~Session() {
		if (stream && owner == getpid()) {
			uint64_t ignored[5]{};
			etrace_training_close_v1(stream, 0, ignored);
		}
	}
};

Session* session(PyObject* capsule) {
	auto* s = static_cast<Session*>(PyCapsule_GetPointer(capsule, kStream));
	if (!s)
		return nullptr;
	if (!s->stream) {
		PyErr_SetString(PyExc_RuntimeError, "closed training session");
		return nullptr;
	}
	return s;
}

void release(PyObject* capsule) {
	std::unique_ptr<Session> owner(static_cast<Session*>(PyCapsule_GetPointer(capsule, kStream)));
}

PyObject* open_stream(PyObject*, PyObject* config) {
	char* bytes = nullptr;
	Py_ssize_t size = 0;
	if (PyBytes_AsStringAndSize(config, &bytes, &size) != 0)
		return nullptr;
	try {
		auto s = std::make_unique<Session>();
		s->stream = etrace_training_open_v1(bytes, static_cast<size_t>(size));
		if (!s->stream)
			return PyErr_Format(PyExc_ValueError,
			                    "invalid training configuration or unavailable publisher");
		auto* capsule = PyCapsule_New(s.get(), kStream, release);
		if (capsule)
			s.release();
		return capsule;
	} catch (const std::bad_alloc&) {
		return PyErr_NoMemory();
	} catch (...) {
		return PyErr_Format(PyExc_RuntimeError, "training session creation failed");
	}
}

PyObject* push(PyObject*, PyObject* const* args, Py_ssize_t count) {
	if (count != 5)
		return PyErr_Format(PyExc_TypeError, "expected session, STEP flag, step and time interval");
	auto* s = session(args[0]);
	if (!s)
		return nullptr;
	auto* complete = args[1];
	if (!PyBool_Check(complete))
		return PyErr_Format(PyExc_TypeError, "expected STEP flag");
	std::array<uint64_t, 3> values{};
	for (size_t i = 0; i < values.size(); ++i) {
		auto* item = args[i + 2];
		if (!PyLong_CheckExact(item))
			return PyErr_Format(PyExc_ValueError, "invalid training step or timestamp");
		values[i] = PyLong_AsUnsignedLongLong(item);
		if (values[i] == UINT64_MAX && PyErr_Occurred()) {
			PyErr_Clear();
			return PyErr_Format(PyExc_ValueError, "training step or timestamp outside uint64 range");
		}
	}
	// With the GIL held, no Python conversion above can call out to a user integer subclass.
	const int result = etrace_training_push_v2(s->stream, values[0], values[1], values[2], complete == Py_True);
	if (result == -2)
		return PyErr_Format(PyExc_RuntimeError, "create a new training session after fork");
	if (result < 0)
		return PyErr_Format(PyExc_ValueError, "invalid training boundary");
	return PyBool_FromLong(result);
}

PyObject* close_stream(PyObject*, PyObject* args) {
	PyObject* capsule = nullptr;
	int timeout_ms = 0;
	if (!PyArg_ParseTuple(args, "Oi", &capsule, &timeout_ms))
		return nullptr;
	if (timeout_ms < 0 || timeout_ms > 300000)
		return PyErr_Format(PyExc_ValueError, "invalid training stream timeout");
	auto* s = session(capsule);
	if (!s)
		return nullptr;
	if (s->owner != getpid())
		return PyErr_Format(PyExc_RuntimeError, "cannot close an inherited training session");
	// Invalidate the capsule before dropping the GIL. A concurrent producer cannot
	// retain a stale native pointer as it executes its entire enqueue under the GIL.
	auto* handle = std::exchange(s->stream, nullptr);
	uint64_t counters[5]{};
	int status;
	Py_BEGIN_ALLOW_THREADS status = etrace_training_close_v1(handle, static_cast<unsigned>(timeout_ms), counters);
	Py_END_ALLOW_THREADS if (status) return PyErr_Format(PyExc_RuntimeError, "training stream shutdown failed");
	return Py_BuildValue("(KKKKK)", static_cast<unsigned long long>(counters[0]),
	                     static_cast<unsigned long long>(counters[1]), static_cast<unsigned long long>(counters[2]),
	                     static_cast<unsigned long long>(counters[3]),
	                     static_cast<unsigned long long>(counters[4]));
}

PyMethodDef methods[] = {
        {"open", open_stream, METH_O, nullptr},
        {"push", reinterpret_cast<PyCFunction>(reinterpret_cast<void (*)()>(push)), METH_FASTCALL, nullptr},
        {"close", close_stream, METH_VARARGS, nullptr},
        {nullptr, nullptr, 0, nullptr}};
PyModuleDef module = {
        PyModuleDef_HEAD_INIT, "_etrace_training", nullptr, 0, methods, nullptr, nullptr, nullptr, nullptr};
}  // namespace

PyMODINIT_FUNC PyInit__etrace_training() {
	return PyModule_Create(&module);
}
