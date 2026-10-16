"""Compile-time execution of the deployed C++ logic, not physical hardware tests.

Use the installed ESP32 compiler (or host g++) to evaluate constexpr assertions.
Only constexpr qualifiers and I/O stubs are added to extracted firmware bodies;
no service-history/queue algorithm is reimplemented in Python.
"""
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
FIRMWARE = ROOT / "firmware/smart_queue_cloud/smart_queue_cloud.ino"


def compiler_path():
    host = shutil.which("g++")
    if host:
        return host
    base = Path(os.environ.get("LOCALAPPDATA", "")) / "Arduino15/packages/esp32/tools/esp-x32"
    return next((str(path) for path in sorted(base.glob("*/bin/xtensa-esp32-elf-g++.exe"), reverse=True)), None)


class TestFirmwareServiceHistory(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.compiler = compiler_path()
        if cls.compiler is None:
            raise unittest.SkipTest("A C++17 compiler is required for actual firmware logic assertions")
        source = FIRMWARE.read_text(encoding="utf-8")
        constants = "\n".join(re.findall(r"^constexpr [^\n]+;", source, re.MULTILINE))
        start = source.index("struct ServiceHistory {")
        history = source[start:source.index("\n};", start) + 3]
        # Add constexpr only to extracted member functions, never mutable data fields.
        # In particular, `bool havePreviousExit` is a state variable, not a function.
        history = re.sub(r"^(  )(void|bool|double) (?=[A-Za-z_]\w*\s*\()", r"\1constexpr \2 ", history, flags=re.MULTILINE)
        def function(signature):
            start = source.index(signature)
            return "constexpr " + source[start:source.index("\n}", start) + 2]
        cls.prelude = """#include <stdint.h>
#include <stddef.h>
#include <math.h>
""" + constants + "\n" + history + """
struct SerialStub {
  template <typename T> constexpr void print(T) {}
  template <typename T> constexpr void println(T) {}
};
struct AnalyticsStub { uint32_t exits = 0; constexpr void recordExit() { ++exits; } };
struct Simulation {
  ServiceHistory serviceHistory;
  SerialStub Serial;
  AnalyticsStub analytics;
  uint32_t queueCount = 0, totalExits = 0, ignoredEmptyExits = 0;
""" + function("void acceptExit(uint32_t now)") + "\n" + function("double estimatedWaitMinutes()") + "\n};\n"
        cls.source = source

    def check_cpp(self, body):
        with tempfile.TemporaryDirectory() as root:
            source = Path(root) / "check.cpp"
            source.write_text(self.prelude + '\nstatic_assert([]() constexpr { Simulation s{}; '
                              + body + '\n}(), "Firmware regression");\n', encoding="utf-8")
            result = subprocess.run([self.compiler, "-std=c++17", "-c", str(source), "-o", str(Path(root)/"check.o")],
                                    capture_output=True, text=True, timeout=30)
            self.assertEqual(result.returncode, 0, result.stderr)

    def test_no_history_uses_two_minute_baseline(self):
        self.check_cpp("s.queueCount=11; return s.estimatedWaitMinutes()==22 && !s.serviceHistory.hasMeasuredEstimate();")

    def test_one_plausible_interval_still_uses_baseline(self):
        self.check_cpp("s.queueCount=10;s.acceptExit(100);s.acceptExit(60100);return s.serviceHistory.count==1 && s.estimatedWaitMinutes()==16 && !s.serviceHistory.hasMeasuredEstimate();")

    def test_two_plausible_intervals_use_measured_average(self):
        self.check_cpp("s.queueCount=10;s.acceptExit(100);s.acceptExit(60100);s.acceptExit(180100);return s.serviceHistory.count==2 && s.serviceHistory.hasMeasuredEstimate() && s.estimatedWaitMinutes()==10.5;")

    def test_rapid_exits_count_but_do_not_accumulate_measurements(self):
        self.check_cpp("s.queueCount=40;for(uint32_t t=0;t<=20000;t+=1000)s.acceptExit(t);return s.totalExits==21 && s.queueCount==19 && s.serviceHistory.count==0 && s.serviceHistory.previousExitMs==20000 && s.estimatedWaitMinutes()==38;")

    def test_minimum_boundary_and_rejected_interval_does_not_replace_history(self):
        self.check_cpp("s.queueCount=10;s.acceptExit(0);s.acceptExit(10000);s.acceptExit(20000);s.acceptExit(20100);return s.serviceHistory.count==2 && s.serviceHistory.hasMeasuredEstimate() && s.serviceHistory.averageMinutes()==1.0/6 && s.queueCount==6;")

    def test_zero_queue_always_zero_wait(self):
        self.check_cpp("if(s.estimatedWaitMinutes()!=0)return false;s.queueCount=3;s.acceptExit(0);s.acceptExit(60000);s.acceptExit(120000);return s.serviceHistory.hasMeasuredEstimate() && s.queueCount==0 && s.estimatedWaitMinutes()==0;")

    def test_idle_expiry_boundary_and_next_exit_reanchors(self):
        self.check_cpp("s.queueCount=10;s.acceptExit(0);s.acceptExit(60000);s.acceptExit(120000);s.serviceHistory.expire(719999);if(!s.serviceHistory.hasMeasuredEstimate())return false;s.serviceHistory.expire(720000);if(s.serviceHistory.hasMeasuredEstimate() || s.estimatedWaitMinutes()!=14)return false;s.acceptExit(720000);return s.serviceHistory.count==0 && s.serviceHistory.previousExitMs==720000;")

    def test_rollover_interval_and_expiry(self):
        self.check_cpp("s.queueCount=10;uint32_t t=UINT32_MAX-20000;s.acceptExit(t);s.acceptExit(uint32_t(t+15000));s.acceptExit(uint32_t(t+30000));if(s.serviceHistory.averageMinutes()!=0.25)return false;s.serviceHistory.expire(uint32_t(t+630000));return !s.serviceHistory.hasMeasuredEstimate() && s.serviceHistory.count==0;")

    def test_empty_exit_does_not_change_service_history(self):
        self.check_cpp("s.queueCount=1;s.acceptExit(100);s.acceptExit(60100);return s.totalExits==1 && s.ignoredEmptyExits==1 && s.analytics.exits==1 && s.serviceHistory.count==0 && s.serviceHistory.previousExitMs==100;")

    def test_only_five_recent_plausible_intervals_retained(self):
        self.check_cpp("s.queueCount=20;uint32_t t=0;s.acceptExit(t);for(uint32_t i=1;i<=6;++i){t+=i*10000;s.acceptExit(t);}return s.serviceHistory.count==5 && s.serviceHistory.averageMinutes()==2.0/3;")

    def test_telemetry_wait_source_uses_same_baseline_measured_gate(self):
        self.assertIn("serviceHistory.averageMinutes(), serviceHistory.hasMeasuredEstimate() ? 1 : 0", self.source)
        self.assertIn("service_time_min=%.3f|wait_source=%d", self.source)


if __name__ == "__main__":
    unittest.main()
