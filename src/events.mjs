import anchor from '@coral-xyz/anchor';
import bs58 from 'bs58';
import {PublicKey} from '@solana/web3.js';
import {PROGRAM,IDL,IDL_BLOB} from './protocol.mjs';
import {assert} from './core.mjs';
import {resolveReadMessage} from './transaction-version.mjs';
const coder=new anchor.BorshCoder(IDL),parser=new anchor.EventParser(PROGRAM,coder);
const TAG=Buffer.from('e445a52e51cb9a1d','hex');
const key=v=>new PublicKey(v).toBase58();
const uint=(v,bits=64)=>{const n=BigInt(v.toString());assert(n>=0n&&n<1n<<BigInt(bits),'UNSIGNED_FIELD');return n.toString()};
const i32=v=>{assert(Number.isInteger(v)&&v>=-2147483648&&v<=2147483647,'BIN_ID');return v};
const names=new Set(['Swap','Swap2Evt','AddLiquidity','RemoveLiquidity','Rebalancing','PositionCreate','ClaimFee','ClaimFee2']);
export function normalize(e,pool){
 if(!names.has(e.name)||key(e.data.lb_pair)!==pool)return null;
 const d=e.data,base={event:e.name,pool};
 if(e.name==='Swap'||e.name==='Swap2Evt'){
  assert(typeof d.swap_for_y==='boolean','SWAP_DIRECTION');
  const r={...base,kind:'swap',from:key(d.from),startBinId:i32(d.start_bin_id),endBinId:i32(d.end_bin_id),swapForY:d.swap_for_y,direction:d.swap_for_y?'X_TO_Y':'Y_TO_X',amountInRaw:uint(d.amount_in),amountOutRaw:uint(d.amount_out),feeBpsFieldRaw:uint(d.fee_bps,128),protocolFeeRaw:uint(d.protocol_fee),hostFeeRaw:uint(d.host_fee),perBinStatus:'UNAVAILABLE',legacyFeeRaw:null,mmFeeRaw:null,feeToken:null};
  if(e.name==='Swap'){r.legacyFeeRaw=uint(d.fee);return r}
  assert(typeof d.fees_on_input==='boolean'&&typeof d.fees_on_token_x==='boolean','FEE_FLAGS');
  return {...r,amountLeftRaw:uint(d.amount_left),mmFeeRaw:uint(d.mm_fee),limitOrderFeeRaw:uint(d.limit_order_fee),feeOnInput:d.fees_on_input,feeToken:d.fees_on_token_x?'X':'Y'};
 }
 const r={...base,kind:'liquidity',position:key(d.position),actor:key(d.owner??d.from),amountsStatus:'EVENT_FIELDS_NOT_TRANSFER_RECONCILED'};
 if(e.name==='AddLiquidity'||e.name==='RemoveLiquidity'){
  assert(Array.isArray(d.amounts)&&d.amounts.length===2,'LIQUIDITY_AMOUNTS');
  Object.assign(r,{amountXRaw:uint(d.amounts[0]),amountYRaw:uint(d.amounts[1]),activeBinId:i32(d.active_bin_id)});
 }
 if(e.name==='ClaimFee'||e.name==='ClaimFee2')Object.assign(r,{feeXRaw:uint(d.fee_x),feeYRaw:uint(d.fee_y)});
 if(e.name==='Rebalancing')Object.assign(r,{withdrawXRaw:uint(d.x_withdrawn_amount),withdrawYRaw:uint(d.y_withdrawn_amount),addXRaw:uint(d.x_added_amount),addYRaw:uint(d.y_added_amount),feeXRaw:uint(d.x_fee_amount),feeYRaw:uint(d.y_fee_amount),oldMinId:i32(d.old_min_id),oldMaxId:i32(d.old_max_id),newMinId:i32(d.new_min_id),newMaxId:i32(d.new_max_id),activeBinId:i32(d.active_bin_id)});
 return r;
}
export function collapseTwin(rows,calls){
 if(calls!==1||rows.length!==2)return rows;
 const a=rows.find(x=>x.event==='Swap'),b=rows.find(x=>x.event==='Swap2Evt');
 if(!a||!b||a.source!==b.source||a.outerIndex!==b.outerIndex)return rows;
 return ['pool','from','startBinId','endBinId','direction','amountInRaw','amountOutRaw','feeBpsFieldRaw','protocolFeeRaw','hostFeeRaw'].every(k=>a[k]===b[k])?[b]:rows;
}
const instructionTypes=IDL.instructions.map(i=>({tag:Buffer.from(i.discriminator),name:i.name,poolIndex:i.accounts.findIndex(a=>a.name==='lb_pair')})).filter(i=>i.poolIndex>=0);
const kind=n=>/^swap/i.test(n)?'swap':/^add_liquidity/i.test(n)?'AddLiquidity':/^remove_liquidity/i.test(n)?'RemoveLiquidity':/^rebalance_liquidity/i.test(n)?'Rebalancing':null;
const fingerprint=r=>JSON.stringify(Object.fromEntries(Object.entries(r).filter(([k])=>!['source','outerIndex','innerIndex'].includes(k))));
export function decodeTransaction(pool,signature,tx,block,providerIndex=null){
 assert(tx?.transaction?.signatures?.[0]===signature&&Number.isSafeInteger(tx.slot)&&tx.meta&&Object.hasOwn(tx.meta,'err'),'TX_IDENTITY');
 let txIndex,orderSource;
 if(block){assert(Array.isArray(block.signatures)&&new Set(block.signatures).size===block.signatures.length,'BLOCK_ORDER');txIndex=block.signatures.indexOf(signature);assert(txIndex>=0,'BLOCK_TX_MISSING');if(providerIndex!==null)assert(txIndex===providerIndex,'BATCH_BLOCK_ORDER_MISMATCH');orderSource='BLOCK_SIGNATURES';}
 else {assert(Number.isSafeInteger(providerIndex)&&providerIndex>=0&&tx.transactionIndex===providerIndex,'PROVIDER_INDEX');txIndex=providerIndex;orderSource='PROVIDER_INDEX_UNVERIFIED';}
 const {msg,meta,keys,version}=resolveReadMessage(tx);
 const base={pool,signature,slot:tx.slot,txIndex,orderSource,blockTime:tx.blockTime??null,version,idlBlob:IDL_BLOB,success:meta.err===null};
 if(!base.success)return {...base,status:'FAILED_CHAIN_TRANSACTION',events:[],gaps:[]};
 const gaps=[],cpi=[],logs=[],calls={swap:0,AddLiquidity:0,RemoveLiquidity:0,Rebalancing:0};
 if(!Number.isSafeInteger(tx.blockTime))gaps.push('BLOCK_TIME_MISSING');
 function inspect(ix,outerIndex,innerIndex){
  if(keys[ix.programIdIndex]!==PROGRAM.toBase58())return;
  const raw=Buffer.from(bs58.decode(ix.data));
  if(raw.subarray(0,8).equals(TAG)){
   const e=coder.events.decode(raw.subarray(8).toString('base64'));
   if(!e){gaps.push('UNKNOWN_CPI_EVENT');return}
   const row=normalize(e,pool);if(row)cpi.push({...row,source:'CPI',outerIndex,innerIndex});
   return;
  }
  const match=instructionTypes.find(i=>raw.subarray(0,i.tag.length).equals(i.tag));
  if(!match||keys[ix.accounts[match.poolIndex]]!==pool)return;
  const k=kind(match.name);if(k)calls[k]++;
 }
 const groups=new Map((meta.innerInstructions??[]).map(g=>[g.index,g.instructions]));
 for(const [outerIndex,ix] of msg.instructions.entries()){
  inspect(ix,outerIndex,null);
  for(const [innerIndex,inner] of (groups.get(outerIndex)??[]).entries())inspect(inner,outerIndex,innerIndex);
 }
 if(meta.innerInstructions==null)gaps.push('INNER_INSTRUCTIONS_UNAVAILABLE');
 if(Array.isArray(meta.logMessages)){
  for(const e of parser.parseLogs(meta.logMessages)){const row=normalize(e,pool);if(row)logs.push({...row,source:'LOG',outerIndex:null,innerIndex:null})}
 }else gaps.push('LOGS_UNAVAILABLE');
 if(cpi.length&&logs.length&&JSON.stringify(cpi.map(fingerprint))!==JSON.stringify(logs.map(fingerprint)))gaps.push('CPI_LOG_EVENT_MISMATCH');
 if(!cpi.length&&logs.length)gaps.push('LOG_ONLY_NO_INSTRUCTION_PATH');
 const chosen=cpi.length?cpi:logs;
 const swaps=collapseTwin(chosen.filter(r=>r.kind==='swap'),calls.swap);
 const keep=new Set(swaps);
 const rows=chosen.filter(r=>r.kind!=='swap'||keep.has(r));
 if(swaps.length!==calls.swap)gaps.push('SWAP_CALL_EVENT_COUNT_MISMATCH');
 for(const k of ['AddLiquidity','RemoveLiquidity','Rebalancing'])if(calls[k]!==rows.filter(r=>r.event===k).length)gaps.push(k.toUpperCase()+'_CALL_EVENT_COUNT_MISMATCH');
 const events=rows.map((r,eventIndex)=>({...r,...base,eventIndex,id:signature+':'+eventIndex}));
 return {...base,status:gaps.length?'PARTIAL':'DECODED_UNVERIFIED',calls,events,gaps:[...new Set(gaps)]};
}
