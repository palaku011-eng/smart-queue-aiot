"""Run Apps Script logic against an in-memory Sheets API; no Google access."""
import json
from pathlib import Path
import shutil
import subprocess
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / "google_sheets" / "google_sheets_webhook.gs"

HARNESS = r"""
const vm=require('node:vm'),assert=require('node:assert/strict'),fs=require('node:fs');
const input=JSON.parse(fs.readFileSync(0,'utf8'));
const sheets=new Map();let flushFailure=false;
class Sheet {
 constructor(){this.rows=[];}
 getLastRow(){return this.rows.length;}
 appendRow(r){this.rows.push([...r]);}
 setFrozenRows(n){this.frozen=n;}
 hideColumns(n){this.hidden=n;}
 getRange(r,c,n,m){return {
  getValues:()=>Array.from({length:n},(_,i)=>Array.from({length:m},(_,j)=>this.rows[r-1+i]?.[c-1+j]??'')),
  setValues:values=>values.forEach((row,i)=>{this.rows[r-1+i]??=[];row.forEach((v,j)=>this.rows[r-1+i][c-1+j]=v);})
 };}
}
const book={getSheetByName:name=>sheets.get(name),insertSheet:name=>{const s=new Sheet();sheets.set(name,s);return s;}};
function context(){const c={Date,Map,Set,Number,String,Array,JSON,Object,
 SpreadsheetApp:{getActiveSpreadsheet:()=>book,flush:()=>{if(flushFailure)throw Error('simulated outage');}},
 PropertiesService:{getScriptProperties:()=>({getProperty:()=> 'test-token'})},
 LockService:{getScriptLock:()=>({waitLock(){},releaseLock(){}})},
 ContentService:{MimeType:{JSON:'json'},createTextOutput:text=>({setMimeType:()=>JSON.parse(text)})}};
 vm.createContext(c);vm.runInContext(input.script,c);return c;}
let c=context();
function sample(seq,seconds=seq-1,changes={},session='test'){
 return {row_id:session+':'+seq,session_id:session,sample_sequence:seq,
 received_at_utc:new Date(Date.UTC(2026,9,17)+seconds*1000).toISOString(),
 queue_count:2,estimated_wait_min:4,current_status:'LOW',queue_trend:'STABLE',
 accepted_entries:2,accepted_exits:0,...changes};}
function post(rows,token='test-token') {return c.doPost({postData:{contents:JSON.stringify({schema_version:1,sync_token:token,rows})}});}
function activity(){return sheets.get('QueueActivity').rows.slice(1);}
"""


@unittest.skipUnless(shutil.which("node"), "Node required to execute Apps Script regression tests")
class GoogleSheetsTests(unittest.TestCase):
    def run_script(self, code):
        result = subprocess.run(["node", "-e", HARNESS + code],
            input=json.dumps({"script": SCRIPT.read_text(encoding="utf-8")}),
            capture_output=True, encoding="utf-8", timeout=20)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_compact_changes_and_heartbeat_preserve_all_raw_rows(self):
        self.run_script(r"""
const rows=Array.from({length:50},(_,i)=>sample(i+1));
assert.equal(post(rows).ok,true);assert.equal(activity().length,1);
assert.equal(post([sample(51,50,{estimated_wait_min:4.1}),sample(52,60)]).ok,true);
assert.equal(activity().length,2);
post([sample(53,61,{queue_count:3,accepted_entries:3}),sample(54,62,{queue_count:3,accepted_entries:3}),
 sample(55,63,{queue_count:3,accepted_entries:3,estimated_wait_min:5.2}),
 sample(56,64,{queue_count:3,accepted_entries:3,estimated_wait_min:5.2,queue_trend:'RISING'})]);
assert.equal(activity().length,5);assert.equal(sheets.get('HardwareTelemetry').rows.length,57);
assert.equal(sheets.get('QueueActivity').hidden,9);assert.equal(sheets.get('QueueActivity').frozen,1);
assert.deepEqual(Array.from(activity()[0].slice(0,8)),
 [sample(1).received_at_utc,2,4,'LOW','STABLE',2,0,'USB/test']);
""")

    def test_retry_and_restart_do_not_duplicate_raw_or_activity(self):
        self.run_script(r"""
const rows=[sample(1),sample(2,1,{queue_count:3,accepted_entries:3})];
post(rows);c=context();const reply=post(rows);
assert.equal(reply.duplicates,2);assert.equal(reply.activity_inserted,0);
assert.equal(activity().length,2);assert.equal(sheets.get('HardwareTelemetry').rows.length,3);
// Filtered samples in an earlier retry cannot be appended behind newer history.
post([sample(3,2,{queue_count:3,accepted_entries:3})]);
post([sample(4,3,{queue_count:4,accepted_entries:4})]);
post([sample(3,2,{queue_count:3,accepted_entries:3})]);assert.equal(activity().length,3);
""")

    def test_lost_ack_and_partial_completion_recover_idempotently(self):
        self.run_script(r"""
flushFailure=true;assert.equal(post([sample(1)]).ok,false);
flushFailure=false;c=context();assert.equal(post([sample(1)]).ok,true);assert.equal(activity().length,1);
// Raw write succeeded but activity write did not: repeat all input rows.
sheets.delete('QueueActivity');const reply=post([sample(1)]);
assert.equal(reply.duplicates,1);assert.equal(reply.activity_inserted,1);
""")

    def test_backfill_preserves_raw_and_can_be_repeated(self):
        self.run_script(r"""
post([sample(1),sample(2),sample(3,60),sample(1,70,{},'other')]);
sheets.delete('QueueActivity');const original=JSON.stringify(sheets.get('HardwareTelemetry').rows);
assert.equal(c.refreshQueueActivity(),3);assert.equal(c.refreshQueueActivity(),0);
assert.equal(JSON.stringify(sheets.get('HardwareTelemetry').rows),original);
""")

    def test_authentication_and_invalid_activity_never_fabricate_rows(self):
        self.run_script(r"""
assert.equal(post([sample(1)],'wrong-token').error,'unauthorized');assert.equal(sheets.size,0);
post([sample(1),sample(2,1,{queue_count:'',estimated_wait_min:'NaN'})]);
assert.equal(activity().length,1);
post([sample(3,2,{queue_count:0,accepted_entries:0,accepted_exits:0})]);
assert.equal(activity().length,2); // Reboot/reset is a meaningful observed change.
""")

    def test_existing_incompatible_presentation_sheet_is_never_overwritten(self):
        self.run_script(r"""
const sheet=book.insertSheet('QueueActivity');sheet.appendRow(['existing','user data']);
const original=JSON.stringify(sheet.rows);assert.equal(post([sample(1)]).ok,false);
assert.equal(JSON.stringify(sheet.rows),original);
""")


if __name__ == "__main__":
    unittest.main()
