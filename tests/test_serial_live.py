"""USB parsing and reader lifecycle tests; no hardware, network, or ML DLLs."""

import io
import subprocess
import sys
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock, patch

from local_live.serial_live import (
    FRESH_SECONDS, MAX_LINE_BYTES, SerialLive, detect_port, open_serial, parse_telemetry_line,
)

LINE = b"SQ|q=2|er=1.000|xr=0.500|ng=0.500|avg=1.500|wait=4.000|status=0|trend=1|wifi=0|cloud=0"
FEATURES = ["queue_count", "entry_rate_per_min", "exit_rate_per_min", "net_growth_rate_per_min",
            "rolling_avg_queue", "queue_trend", "estimated_wait_min", "current_status"]


def changed(key, value):
    fields = LINE.decode().split("|")
    return "|".join(key + "=" + str(value) if field.startswith(key + "=") else field for field in fields)


class TestSerialParsing(unittest.TestCase):
    def test_valid_line_and_exact_feature_snapshot(self):
        result = parse_telemetry_line(LINE + b"\r\n")
        self.assertEqual(list(result["telemetry"]), FEATURES)
        self.assertEqual(result["telemetry"], {
            "queue_count":2, "entry_rate_per_min":1.0, "exit_rate_per_min":0.5,
            "net_growth_rate_per_min":0.5, "rolling_avg_queue":1.5,
            "queue_trend":"RISING", "estimated_wait_min":4.0, "current_status":"LOW"})
        self.assertNotIn("minute", result["telemetry"])

    def test_diagnostics_and_boot_bytes_ignored(self):
        for line in (b"WiFi disconnected", "ENTRY accepted | Queue: 3", b"", b"\xffBoot"):
            self.assertIsNone(parse_telemetry_line(line))

    def test_malformed_lines_rejected(self):
        for line in (b"SQ|", LINE + b"|q=3", LINE + b"|extra=1", LINE.replace(b"|wifi=0", b""),
                     LINE + b"|", LINE.replace(b"avg=1.500", b"avg=x=y"), LINE + b"\xff",
                     b"SQ|" + b"x" * MAX_LINE_BYTES):
            with self.subTest(line=line), self.assertRaises(ValueError):
                parse_telemetry_line(line)

    def test_status_decoding(self):
        for code, label in ((0,"LOW"), (1,"MEDIUM"), (2,"HIGH")):
            self.assertEqual(parse_telemetry_line(changed("status",code))["telemetry"]["current_status"],label)

    def test_trend_decoding(self):
        for code, label in ((-1,"FALLING"), (0,"STABLE"), (1,"RISING")):
            self.assertEqual(parse_telemetry_line(changed("trend",code))["telemetry"]["queue_trend"],label)

    def test_negative_net_growth_preserved(self):
        self.assertEqual(parse_telemetry_line(changed("ng",-2.3))["telemetry"]["net_growth_rate_per_min"],-2.3)

    def test_negative_queue_and_overflow_rejected(self):
        for value in (-1, 2**32, "2.5", "True"):
            with self.assertRaises(ValueError):
                parse_telemetry_line(changed("q",value))

    def test_negative_rates_wait_and_average_rejected(self):
        for key in ("er", "xr", "avg", "wait"):
            with self.subTest(key=key), self.assertRaises(ValueError):
                parse_telemetry_line(changed(key,-0.1))

    def test_all_fields_reject_nan_infinity_and_invalid_numeric_values(self):
        for key in ("q","er","xr","ng","avg","wait","status","trend","wifi","cloud"):
            for value in ("NaN","inf","-inf","1e999","True","1_000","", "secret-value"):
                with self.subTest(key=key,value=value), self.assertRaises(ValueError) as caught:
                    parse_telemetry_line(changed(key,value))
                self.assertNotIn("secret-value", str(caught.exception))

    def test_invalid_codes(self):
        for key,value in (("status",-1),("status",3),("trend",2),("wifi",2),("cloud",-1),("trend","0.5")):
            with self.subTest(key=key,value=value), self.assertRaises(ValueError):
                parse_telemetry_line(changed(key,value))

    def test_wifi_flag(self):
        for value in (0,1):
            self.assertIs(parse_telemetry_line(changed("wifi",value))["wifi_connected"],bool(value))

    def test_cloud_flag_independent_of_wifi(self):
        result=parse_telemetry_line(changed("cloud",1))
        self.assertTrue(result["cloud_synced"])
        self.assertFalse(result["wifi_connected"])


class TestSerialReader(unittest.TestCase):
    def setUp(self):
        self.predictor=Mock()
        self.predictor.predict.return_value={"predicted_status":"HIGH", "prediction_horizon_minutes":10,
                                             "probabilities":{"LOW":0.1,"MEDIUM":0.2,"HIGH":0.7}}
        self.reader=SerialLive(serial_factory=Mock(), port_detector=Mock(return_value=None), predictor=self.predictor)

    def test_missing_device_returns_waiting(self):
        result=self.reader.latest()
        self.assertFalse(result["ok"])
        self.assertEqual(result["error"],"Waiting for ESP32 USB connection")
        self.assertNotIn("telemetry",result)
        self.predictor.predict.assert_not_called()

    def test_latest_cached_result_and_predictor_reuse(self):
        with patch("local_live.serial_live._create_predictor",return_value=self.predictor) as factory:
            self.reader._predictor=None
            self.reader._accept_line(LINE)
            for _ in range(3):
                result=self.reader.latest()
            self.assertTrue(result["ok"])
            self.assertEqual(result["prediction"],self.predictor.predict.return_value)
            factory.assert_called_once()
            self.predictor.predict.assert_called_once_with(parse_telemetry_line(LINE)["telemetry"])
            self.reader._accept_line(changed("q",3).encode())
            self.reader.latest()
            self.assertEqual(self.predictor.predict.call_count,2)
            factory.assert_called_once()

    def test_predictions_do_not_hold_reader_lock(self):
        self.reader._accept_line(LINE)
        def predict(snapshot):
            self.assertTrue(self.reader._lock.acquire(blocking=False))
            self.reader._lock.release()
            return {"predicted_status":"LOW"}
        self.predictor.predict.side_effect=predict
        self.reader.latest()

    def test_disabled_ml_never_imports_predictor(self):
        self.reader._accept_line(LINE)
        self.reader._predictor=None
        with patch("local_live.serial_live._create_predictor",side_effect=AssertionError) as factory:
            self.assertTrue(self.reader.latest(predict=False)["ok"])
            factory.assert_not_called()

    def test_model_failure_keeps_telemetry_live_and_retries_later(self):
        self.reader._accept_line(LINE)
        self.predictor.predict.side_effect=ImportError("secret DLL failure")
        result=self.reader.latest()
        self.assertTrue(result["ok"])
        self.assertIsNone(result["prediction"])
        self.assertNotIn("secret",str(result))
        self.reader.latest()
        self.predictor.predict.assert_called_once()

    def test_stale_data_not_live_and_not_predicted(self):
        with patch("local_live.serial_live.time.monotonic",return_value=10) as clock:
            self.reader._accept_line(LINE)
            clock.return_value=10+FRESH_SECONDS+0.1
            result=self.reader.latest()
        self.assertFalse(result["ok"])
        self.assertEqual(result["telemetry"]["queue_count"],2)
        self.predictor.predict.assert_not_called()

    def test_snapshot_copies_prevent_caller_mutation(self):
        self.reader._accept_line(LINE)
        result=self.reader.latest()
        result["telemetry"]["queue_count"]=999
        result["prediction"]["probabilities"]["HIGH"]=0
        again=self.reader.latest()
        self.assertEqual(again["telemetry"]["queue_count"],2)
        self.assertEqual(again["prediction"]["probabilities"]["HIGH"],0.7)

    def test_malformed_line_does_not_replace_last_snapshot(self):
        self.reader._accept_line(LINE)
        self.assertFalse(self.reader._accept_line(b"SQ|q=bad"))
        self.assertEqual(self.reader.latest()["telemetry"]["queue_count"],2)

    def test_fragmented_and_oversized_lines(self):
        chunks=iter([b"diagnostic\nSQ|"+b"x"*600, b"\n"+LINE[:20], LINE[20:]+b"\r\n"])
        def read(size):
            try:
                return next(chunks)
            except StopIteration:
                self.reader._stop.set()
                return b""
        connection=Mock(read=read)
        self.reader._read_connection(connection)
        self.assertEqual(self.reader.latest()["telemetry"]["queue_count"],2)

    def test_silent_connection_returns_for_retry(self):
        connection=Mock()
        connection.read.return_value=b""
        with patch("local_live.serial_live.time.monotonic",side_effect=[0,FRESH_SECONDS+1]):
            self.reader._read_connection(connection)
        connection.read.assert_called_once_with(256)

    def test_disconnect_reconnect_and_close(self):
        first,second=Mock(),Mock()
        factory=Mock(side_effect=[first,second])
        reader=SerialLive(port="COM99",serial_factory=factory)
        resumed=Event()
        def read(connection):
            if connection is first:
                raise OSError("unplugged secret")
            reader._accept_line(LINE)
            self.assertTrue(reader.latest(predict=False)["ok"])
            resumed.set()
            reader._stop.wait(1)
        with patch.object(reader,"_read_connection",side_effect=read), patch("local_live.serial_live.RETRY_SECONDS",0.01):
            reader.start()
            try:
                self.assertTrue(resumed.wait(2))
            finally:
                reader.close()
        self.assertEqual(factory.call_count,2)
        first.close.assert_called_once()
        second.close.assert_called_once()
        self.assertFalse(reader._thread.is_alive())
        self.assertFalse(reader.latest()["ok"])

    def test_concurrent_start_creates_one_reader(self):
        reader=SerialLive(port_detector=Mock(return_value=None))
        with ThreadPoolExecutor(max_workers=8) as executor:
            list(executor.map(lambda _:reader.start(),range(8)))
        thread=reader._thread
        reader.start()
        self.assertIs(thread,reader._thread)
        reader.close()
        self.assertFalse(thread.is_alive())

    def test_environment_port_override(self):
        with patch.dict("os.environ",{"SMART_QUEUE_SERIAL_PORT":"COM17"}):
            reader=SerialLive()
        self.assertEqual(reader.port,"COM17")
        self.assertEqual(SerialLive(port="COM19").port,"COM19")

    def test_detect_prefers_cp210x_and_rejects_ambiguity(self):
        cp=SimpleNamespace(device="COM5",vid=0x10C4,pid=0xEA60)
        esp=SimpleNamespace(device="COM9",vid=0x303A,pid=0x1001)
        unknown=SimpleNamespace(device="COM7",vid=None,pid=None)
        self.assertEqual(detect_port([esp,cp,unknown]),"COM5")
        self.assertEqual(detect_port([esp]),"COM9")
        self.assertIsNone(detect_port([unknown]))
        self.assertIsNone(detect_port([cp,cp]))
        self.assertIsNone(detect_port([]))

    def test_open_serial_uses_bounded_timeout_and_no_intentional_reset(self):
        module=SimpleNamespace(Serial=Mock())
        with patch.dict("sys.modules",{"serial":module}):
            connection=open_serial("COM99")
        module.Serial.assert_called_once_with(port=None,baudrate=115200,timeout=0.25)
        self.assertEqual(connection.port,"COM99")
        self.assertFalse(connection.dtr)
        self.assertFalse(connection.rts)
        connection.open.assert_called_once()

    def test_import_and_telemetry_do_not_require_ml_or_cloud(self):
        script = """
import builtins
original=builtins.__import__
def guarded(name,*args,**kwargs):
    if name.split('.')[0] in {'sklearn','ml','cloud','serial','pandas','numpy','joblib'}:
        raise AssertionError('Unexpected dependency')
    return original(name,*args,**kwargs)
builtins.__import__=guarded
from local_live.serial_live import SerialLive, parse_telemetry_line
line=%r
assert parse_telemetry_line(line)['telemetry']['queue_count']==2
reader=SerialLive()
reader._accept_line(line)
assert reader.latest(predict=False)['ok']
""" % LINE
        result=subprocess.run([sys.executable,"-S","-c",script],capture_output=True,text=True,timeout=10,
                              cwd=Path(__file__).resolve().parents[1])
        self.assertEqual(result.returncode,0,result.stderr)


if __name__ == "__main__":
    unittest.main()
