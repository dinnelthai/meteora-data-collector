import test from 'node:test';
import assert from 'node:assert/strict';
import {PublicKey} from '@solana/web3.js';
import bs58 from 'bs58';
import {IDL,PROGRAM,feeState} from '../src/protocol.mjs';
import {decodeTransaction,normalize,collapseTwin,collapseClaimFeeTwin,instructionKind,DECODER_VERSION} from '../src/events.mjs';
import {openDb,pack,hash} from '../src/core.mjs';
import {decodePending,redecode} from '../src/decode-lane.mjs';
const pool=new PublicKey(Buffer.alloc(32,2)).toBase58(),actor=new PublicKey(Buffer.alloc(32,3)).toBase58();
const signature=bs58.encode(Buffer.alloc(64,4));
const data={lb_pair:pool,from:actor,start_bin_id:-1,end_bin_id:2,swap_for_y:true,amount_in:2n**60n,amount_out:2n,fee_bps:3n,protocol_fee:4n,host_fee:5n,fee:9n};
test('legacy and rich fee remain distinct, only unique twins collapse',()=>{
 const a={...normalize({name:'Swap',data},pool),source:'CPI',outerIndex:0};
 const b={...normalize({name:'Swap2Evt',data:{...data,amount_left:0n,mm_fee:7n,limit_order_fee:0n,fees_on_input:true,fees_on_token_x:true}},pool),source:'CPI',outerIndex:0};
 assert.equal(a.legacyFeeRaw,'9');assert.equal(a.mmFeeRaw,null);assert.equal(b.amountInRaw,(2n**60n).toString());assert.equal(b.feeToken,'X');
 assert.deepEqual(collapseTwin([a,b],1),[b]);assert.equal(collapseTwin([a,b],2).length,2);
 const a1={...a,outerIndex:1},b1={...b,outerIndex:1};
 assert.deepEqual(collapseTwin([a,b,a1,b1],2),[b,b1]);
 assert.deepEqual(collapseTwin([a,b,a,b],2),[b,b]);
 assert.deepEqual(collapseTwin([a,a1,b1],2),[a,b1]);
 assert.equal(normalize({name:'Swap',data},actor),null);
});
function fixture(){
 const tag=Buffer.from(IDL.events.find(x=>x.name==='Swap').discriminator);
 const body=Buffer.alloc(32+32+4+4+8+8+1+8+8+16+8);let p=0;
 for(const x of [pool,actor]){new PublicKey(x).toBuffer().copy(body,p);p+=32}
 body.writeInt32LE(-1,p);p+=4;body.writeInt32LE(2,p);p+=4;
 for(const v of [data.amount_in,2n]){body.writeBigUInt64LE(v,p);p+=8}
 body[p++]=1;for(const v of [9n,4n]){body.writeBigUInt64LE(v,p);p+=8}body.writeBigUInt64LE(3n,p);p+=16;body.writeBigUInt64LE(5n,p);
 const call={programIdIndex:2,accounts:[0],data:bs58.encode(Buffer.from(IDL.instructions.find(x=>x.name==='swap').discriminator))};
 const ix={programIdIndex:2,accounts:[0],data:bs58.encode(Buffer.concat([Buffer.from('e445a52e51cb9a1d','hex'),tag,body]))};
 const tx={slot:11,blockTime:123,version:'legacy',transaction:{signatures:[signature],message:{accountKeys:[pool,actor,PROGRAM.toBase58()],instructions:[call]}},meta:{err:null,innerInstructions:[{index:0,instructions:[ix]}],logMessages:[]}};
 return {tx,block:{signatures:[signature]}};
}
test('actual Borsh CPI bytes decode and missing event is marked',()=>{
 const {tx,block}=fixture();const r=decodeTransaction(pool,signature,tx,block);assert.equal(r.status,'DECODED_UNVERIFIED');assert.equal(r.events.length,1);assert.equal(r.events[0].amountInRaw,(2n**60n).toString());
 tx.meta.innerInstructions=[];assert.ok(decodeTransaction(pool,signature,tx,block).gaps.includes('SWAP_CALL_EVENT_COUNT_MISMATCH'));
 tx.meta.err={InstructionError:[0,'Custom']};assert.equal(decodeTransaction(pool,signature,tx,block).events.length,0);
});
test('decode lane only publishes settled windows and is idempotent',()=>{
 const db=openDb(':memory:');const {tx,block}=fixture(),t=pack(tx),b=pack(block);
 db.prepare('INSERT INTO pool_state VALUES(?,?,?)').run(pool,10,10);
 db.prepare('INSERT INTO transactions VALUES(?,?,?,?,?,?)').run(pool,signature,11,123,t,hash(t));
 db.prepare('INSERT INTO blocks VALUES(?,?,?)').run(11,b,hash(b));
 assert.equal(decodePending(db,pool).decoded,0);
 db.prepare('UPDATE pool_state SET watermark=11').run();assert.equal(decodePending(db,pool).decoded,1);assert.equal(decodePending(db,pool).decoded,0);
 db.close();
});
test('liquidity raw amounts and explicit pool filtering',()=>{
 const d={lb_pair:pool,from:actor,position:actor,amounts:[2n**60n,0n],active_bin_id:-2};
 assert.equal(normalize({name:'AddLiquidity',data:d},pool).amountXRaw,(2n**60n).toString());assert.equal(normalize({name:'RemoveLiquidity',data:d},actor),null);
});

test('IDL remove-all, claim and position calls are classified; unknown pool instruction is partial',()=>{
 assert.equal(instructionKind('remove_all_liquidity'),'RemoveLiquidity');
 assert.equal(instructionKind('claim_fee2'),'ClaimFee');
 assert.equal(instructionKind('initialize_position_pda'),'PositionCreate');
 const {tx,block}=fixture();
 tx.transaction.message.instructions.push({programIdIndex:2,accounts:[1,0],data:bs58.encode(Buffer.from(IDL.instructions.find(x=>x.name==='remove_all_liquidity').discriminator))});
 tx.transaction.message.instructions.push({programIdIndex:2,accounts:[0],data:bs58.encode(Buffer.alloc(8,255))});
 const r=decodeTransaction(pool,signature,tx,block);
 assert.equal(r.calls.RemoveLiquidity,1);
 assert.ok(r.gaps.includes('REMOVELIQUIDITY_CALL_EVENT_COUNT_MISMATCH'));
 assert.ok(r.gaps.includes('UNKNOWN_POOL_INSTRUCTION'));
 assert.equal(r.status,'PARTIAL');
});
test('known but unmodeled pool instruction does not look like clean decoded activity',()=>{
 const {tx,block}=fixture();
 tx.transaction.message.instructions.push({programIdIndex:2,accounts:[0],data:bs58.encode(Buffer.from(IDL.instructions.find(x=>x.name==='set_pair_status').discriminator))});
 const r=decodeTransaction(pool,signature,tx,block);
 assert.equal(r.status,'PARTIAL');
 assert.deepEqual(r.unmodeledInstructions,['set_pair_status']);
 assert.equal(r.decoderVersion,DECODER_VERSION);
});
test('ClaimFee and ClaimFee2 twin events collapse cleanly and DLMM v2 instructions classify',()=>{
 const cf1={...normalize({name:'ClaimFee',data:{lb_pair:pool,position:actor,owner:actor,fee_x:100n,fee_y:200n}},pool),source:'CPI',outerIndex:0};
 const cf2={...normalize({name:'ClaimFee2',data:{lb_pair:pool,position:actor,owner:actor,fee_x:100n,fee_y:200n,active_bin_id:-5}},pool),source:'CPI',outerIndex:0};
 assert.deepEqual(collapseClaimFeeTwin([cf1,cf2],1),[cf2]);
 assert.equal(cf2.activeBinId,-5);
 assert.equal(instructionKind('place_limit_order'),'PlaceLimitOrderEvt');
 assert.equal(instructionKind('cancel_limit_order'),'CancelLimitOrderEvt');
 assert.equal(instructionKind('increase_position_length2'),'IncreasePositionLength');
 assert.equal(instructionKind('decrease_position_length'),'DecreasePositionLength');
});
test('offline re-decode preserves prior evidence, metrics and report history; idempotent repeat',()=>{
 const db=openDb(':memory:');try{
  const {tx,block}=fixture(),t=pack(tx),b=pack(block);
  db.prepare('INSERT INTO pool_state VALUES(?,?,?)').run(pool,10,11);
  db.prepare('INSERT INTO transactions VALUES(?,?,?,?,?,?)').run(pool,signature,11,123,t,hash(t));
  db.prepare('INSERT INTO blocks VALUES(?,?,?)').run(11,b,hash(b));
  const old=pack({status:'DECODE_FAILED',events:[],gaps:['OLD_DECODER']});
  db.prepare('INSERT INTO decoded_transactions VALUES(?,?,?,?,?,?,?,?,?,?)').run(pool,signature,11,null,'DECODE_FAILED',0,0,'["OLD_DECODER"]',hash(t),old);
  const r=redecode(db,pool,signature);assert.equal(r.decodeStatus,'DECODED_UNVERIFIED');
  assert.equal(db.prepare('SELECT old_report_sha FROM decode_revisions').get().old_report_sha,hash(old));
  assert.equal(db.prepare('SELECT sha FROM transactions').get().sha,hash(t));
  assert.equal(db.prepare('SELECT count(*) n FROM tx_metrics').get().n,1);
  assert.equal(redecode(db,pool,signature).status,'UNCHANGED');
  assert.equal(db.prepare('SELECT count(*) n FROM decode_revisions').get().n,1);
 }finally{db.close()}
});
