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
export const DECODER_VERSION='3';
const names=new Set(['Swap','Swap2Evt','AddLiquidity','RemoveLiquidity','Rebalancing','PositionCreate','ClaimFee','ClaimFee2','PlaceLimitOrderEvt','CancelLimitOrderEvt','CloseLimitOrderEvt','IncreasePositionLength','DecreasePositionLength']);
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
 const r={...base,kind:'liquidity',position:key(d.position??d.limit_order),actor:key(d.owner??d.from??d.sender),amountsStatus:'EVENT_FIELDS_NOT_TRANSFER_RECONCILED'};
 if(e.name==='AddLiquidity'||e.name==='RemoveLiquidity'||e.name==='CancelLimitOrderEvt'){
  assert(Array.isArray(d.amounts)&&d.amounts.length===2,'LIQUIDITY_AMOUNTS');
  Object.assign(r,{amountXRaw:uint(d.amounts[0]),amountYRaw:uint(d.amounts[1]),activeBinId:i32(d.active_bin_id??d.active_id)});
 }
 if(e.name==='PlaceLimitOrderEvt')Object.assign(r,{activeBinId:i32(d.active_id)});
 if(e.name==='IncreasePositionLength')Object.assign(r,{lengthDelta:Number(d.length_to_add),side:Number(d.side)});
 if(e.name==='DecreasePositionLength')Object.assign(r,{lengthDelta:Number(d.length_to_remove),side:Number(d.side)});
 if(e.name==='ClaimFee'||e.name==='ClaimFee2'){
  Object.assign(r,{feeXRaw:uint(d.fee_x),feeYRaw:uint(d.fee_y)});
  if(e.name==='ClaimFee2')Object.assign(r,{activeBinId:i32(d.active_bin_id)});
 }
 if(e.name==='Rebalancing')Object.assign(r,{withdrawXRaw:uint(d.x_withdrawn_amount),withdrawYRaw:uint(d.y_withdrawn_amount),addXRaw:uint(d.x_added_amount),addYRaw:uint(d.y_added_amount),feeXRaw:uint(d.x_fee_amount),feeYRaw:uint(d.y_fee_amount),oldMinId:i32(d.old_min_id),oldMaxId:i32(d.old_max_id),newMinId:i32(d.new_min_id),newMaxId:i32(d.new_max_id),activeBinId:i32(d.active_bin_id)});
 return r;
}
const twinKeys=['pool','from','startBinId','endBinId','direction','amountInRaw','amountOutRaw','feeBpsFieldRaw','protocolFeeRaw','hostFeeRaw'];
const claimFeeTwinKeys=['pool','position','actor','feeXRaw','feeYRaw'];
function collapsePairs(rows,calls,aName,bName,keys){
 if(calls<1||rows.length<=calls)return rows;
 const out=[];
 for(let i=0;i<rows.length;i++){
  const x=rows[i],y=rows[i+1];
  if(y&&x.source===y.source&&x.outerIndex===y.outerIndex&&((x.event===aName&&y.event===bName)||(x.event===bName&&y.event===aName))&&keys.every(k=>x[k]===y[k])){
   out.push(x.event===bName?x:y);i++;continue;
  }
  out.push(x);
 }
 return out.length===calls?out:rows;
}
export function collapseTwin(rows,calls){return collapsePairs(rows,calls,'Swap','Swap2Evt',twinKeys)}
export function collapseClaimFeeTwin(rows,calls){return collapsePairs(rows,calls,'ClaimFee','ClaimFee2',claimFeeTwinKeys)}
const instructionTypes=IDL.instructions.map(i=>({tag:Buffer.from(i.discriminator),name:i.name,poolIndex:i.accounts.findIndex(a=>a.name==='lb_pair')}));
export const instructionKind=n=>/^swap(?:_|2|$)/.test(n)?'swap':/^add_liquidity/.test(n)?'AddLiquidity':/^remove_(?:all_)?liquidity/.test(n)?'RemoveLiquidity':/^rebalance_liquidity/.test(n)?'Rebalancing':/^initialize_position/.test(n)?'PositionCreate':/^claim_fee2?$/.test(n)?'ClaimFee':n==='place_limit_order'?'PlaceLimitOrderEvt':n==='cancel_limit_order'?'CancelLimitOrderEvt':/^increase_position_length2?$/.test(n)?'IncreasePositionLength':n==='decrease_position_length'?'DecreasePositionLength':null;
// These maintenance instructions do not independently require a normalized LP/swap event.
const observationOnly=new Set(['initialize_bin_array','initialize_bin_array_bitmap_extension','close_bin_array','close_limit_order_if_empty','update_fees_and_rewards','update_fees_and_reward2']);
const eventKind=e=>e.event==='ClaimFee2'?'ClaimFee':e.event;
const supportedCalls=['swap','AddLiquidity','RemoveLiquidity','Rebalancing','PositionCreate','ClaimFee','PlaceLimitOrderEvt','CancelLimitOrderEvt','IncreasePositionLength','DecreasePositionLength'];
const fingerprint=r=>JSON.stringify(Object.fromEntries(Object.entries(r).filter(([k])=>!['source','outerIndex','innerIndex'].includes(k))));
export function decodeTransaction(pool,signature,tx,block,providerIndex=null){
 assert(tx?.transaction?.signatures?.[0]===signature&&Number.isSafeInteger(tx.slot)&&tx.meta&&Object.hasOwn(tx.meta,'err'),'TX_IDENTITY');
 let txIndex,orderSource;
 if(block){assert(Array.isArray(block.signatures)&&new Set(block.signatures).size===block.signatures.length,'BLOCK_ORDER');txIndex=block.signatures.indexOf(signature);assert(txIndex>=0,'BLOCK_TX_MISSING');if(providerIndex!==null)assert(txIndex===providerIndex,'BATCH_BLOCK_ORDER_MISMATCH');orderSource='BLOCK_SIGNATURES';}
 else {assert(Number.isSafeInteger(providerIndex)&&providerIndex>=0&&tx.transactionIndex===providerIndex,'PROVIDER_INDEX');txIndex=providerIndex;orderSource='PROVIDER_INDEX_UNVERIFIED';}
 const {msg,meta,keys,version}=resolveReadMessage(tx);
 const base={pool,signature,slot:tx.slot,txIndex,orderSource,blockTime:tx.blockTime??null,version,idlBlob:IDL_BLOB,decoderVersion:DECODER_VERSION,success:meta.err===null};
 if(!base.success)return {...base,status:'FAILED_CHAIN_TRANSACTION',events:[],gaps:[]};
 const gaps=[],cpi=[],logs=[],calls=Object.fromEntries(supportedCalls.map(k=>[k,0])),unmodeledInstructions=new Set(),unmodeledEvents=new Set();
 assert(keys.includes(pool),'DECODE_POOL_MEMBERSHIP');
 function observedEvent(e,source,outerIndex,innerIndex){
  if(!names.has(e.name)){
   // Do not claim another pool's explicitly attributed event; unattributed events remain diagnostic only.
   if(e.data?.lb_pair!=null&&key(e.data.lb_pair)===pool){unmodeledEvents.add(e.name);gaps.push('UNMODELED_POOL_EVENT')}
   return null;
  }
  const row=normalize(e,pool);return row?{...row,source,outerIndex,innerIndex}:null;
 }
 if(!Number.isSafeInteger(tx.blockTime))gaps.push('BLOCK_TIME_MISSING');
 function inspect(ix,outerIndex,innerIndex){
  if(keys[ix.programIdIndex]!==PROGRAM.toBase58())return;
  const raw=Buffer.from(bs58.decode(ix.data));
  if(raw.subarray(0,8).equals(TAG)){
   const e=coder.events.decode(raw.subarray(8).toString('base64'));
   if(!e){gaps.push('UNKNOWN_CPI_EVENT');return}
   const row=observedEvent(e,'CPI',outerIndex,innerIndex);if(row)cpi.push(row);
   return;
  }
  const match=instructionTypes.find(i=>raw.subarray(0,i.tag.length).equals(i.tag));
  if(!match){if(ix.accounts.some(i=>keys[i]===pool))gaps.push('UNKNOWN_POOL_INSTRUCTION');return}
  if(match.poolIndex<0){if(ix.accounts.some(i=>keys[i]===pool)){unmodeledInstructions.add(match.name);gaps.push('UNATTRIBUTED_POOL_INSTRUCTION')}return}
  if(keys[ix.accounts[match.poolIndex]]!==pool)return;
  const k=instructionKind(match.name);
  if(k)calls[k]++;
  else if(!observationOnly.has(match.name)){unmodeledInstructions.add(match.name);gaps.push('UNMODELED_POOL_INSTRUCTION')}
 }
 const groups=new Map((meta.innerInstructions??[]).map(g=>[g.index,g.instructions]));
 for(const [outerIndex,ix] of msg.instructions.entries()){
  inspect(ix,outerIndex,null);
  for(const [innerIndex,inner] of (groups.get(outerIndex)??[]).entries())inspect(inner,outerIndex,innerIndex);
 }
 if(meta.innerInstructions==null)gaps.push('INNER_INSTRUCTIONS_UNAVAILABLE');
 if(Array.isArray(meta.logMessages)){
  for(const e of parser.parseLogs(meta.logMessages)){const row=observedEvent(e,'LOG',null,null);if(row)logs.push(row)}
 }else gaps.push('LOGS_UNAVAILABLE');
 if(cpi.length&&logs.length&&JSON.stringify(cpi.map(fingerprint))!==JSON.stringify(logs.map(fingerprint)))gaps.push('CPI_LOG_EVENT_MISMATCH');
 if(!cpi.length&&logs.length)gaps.push('LOG_ONLY_NO_INSTRUCTION_PATH');
 const chosen=cpi.length?cpi:logs;
 const swaps=collapseTwin(chosen.filter(r=>r.kind==='swap'),calls.swap);
 const claimFees=collapseClaimFeeTwin(chosen.filter(r=>eventKind(r)==='ClaimFee'),calls.ClaimFee);
 const keepSwaps=new Set(swaps),keepFees=new Set(claimFees);
 const rows=chosen.filter(r=>(r.kind!=='swap'||keepSwaps.has(r))&&(eventKind(r)!=='ClaimFee'||keepFees.has(r)));
 if(swaps.length!==calls.swap)gaps.push('SWAP_CALL_EVENT_COUNT_MISMATCH');
 for(const k of supportedCalls.filter(k=>k!=='swap'))if(calls[k]!==rows.filter(r=>eventKind(r)===k).length)gaps.push(k.toUpperCase()+'_CALL_EVENT_COUNT_MISMATCH');
 const events=rows.map((r,eventIndex)=>({...r,...base,eventIndex,id:signature+':'+eventIndex}));
 return {...base,status:gaps.length?'PARTIAL':'DECODED_UNVERIFIED',calls,events,unmodeledInstructions:[...unmodeledInstructions].sort(),unmodeledEvents:[...unmodeledEvents].sort(),gaps:[...new Set(gaps)]};
}
