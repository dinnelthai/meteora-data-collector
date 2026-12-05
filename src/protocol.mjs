import {readFileSync} from 'node:fs';
import {createHash} from 'node:crypto';
import anchor from '@coral-xyz/anchor';
import {PublicKey} from '@solana/web3.js';
import {bitmapIndexes} from './bitmap.mjs';
import {decodeMarketBin} from './bin-version.mjs';
import {assert} from './core.mjs';
export const PROGRAM=new PublicKey('LBUZKhRxPF3XUpBCjp4YzTKgLccjZhTSDM9YuVaPwxo');
export const IDL_BLOB='6715f5cf19dffa8651a185ac0dd823218c6a2a75';
const bytes=readFileSync(new URL('../vendor/dlmm.json',import.meta.url));
assert(createHash('sha1').update('blob '+bytes.length+'\0').update(bytes).digest('hex')===IDL_BLOB,'IDL_HASH');
export const IDL=JSON.parse(bytes);
const coder=new anchor.BorshAccountsCoder(IDL);
const pk=x=>new PublicKey(x).toBase58();
const pda=(seed,pool,extra=[])=>PublicKey.findProgramAddressSync([Buffer.from(seed),new PublicKey(pool).toBuffer(),...extra],PROGRAM)[0].toBase58();
export const bitmapAddress=pool=>pda('bitmap',pool);
export function binAddress(pool,index){const b=Buffer.alloc(8);b.writeBigInt64LE(BigInt(index));return pda('bin_array',pool,[b])}
const int=v=>{const n=Number(v.toString());assert(Number.isSafeInteger(n),'INTEGER');return n};
function decode(account,name){assert(account?.owner===PROGRAM.toBase58()&&!account.executable&&account.data?.[1]==='base64','ACCOUNT_OWNER_OR_LAYOUT');return coder.decode(name,Buffer.from(account.data[0],'base64'))}
function mint(a){assert(a&&['TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA','TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb'].includes(a.owner)&&a.data?.[1]==='base64','MINT_OWNER');const b=Buffer.from(a.data[0],'base64');assert(b.length>=82&&b[45]===1,'MINT_LAYOUT');return b[44]}
const fields=(obj,keys)=>Object.fromEntries(keys.map(k=>{const v=obj[k];assert(v!=null,'FEE_PARAMETER_MISSING');return [k,typeof v==='number'?int(v):v.toString()]}));
export function feeState(pair){return {
 static:fields(pair.parameters,['base_factor','filter_period','decay_period','reduction_factor','variable_fee_control','max_volatility_accumulator','min_bin_id','max_bin_id','protocol_share','base_fee_power_factor','function_type','collect_fee_mode']),
 variable:fields(pair.v_parameters,['volatility_accumulator','volatility_reference','index_reference','last_update_timestamp']),
 lastUpdatedAtRaw:pair.last_updated_at.toString(),poolStatus:int(pair.status)
}};
export function probePoolBitmap(pool,result){
 assert(Number.isSafeInteger(result?.context?.slot)&&Array.isArray(result.value)&&result.value.length===2&&result.value[0],'ACCOUNT_CONTEXT');
 const pair=decode(result.value[0],'LbPair');
 const ext=result.value[1]?decode(result.value[1],'BinArrayBitmapExtension'):null;
 if(ext)assert(pk(ext.lb_pair)===pool,'BITMAP_POOL');
 const indexes=bitmapIndexes(pair.bin_array_bitmap,ext?.positive_bin_array_bitmap??null,ext?.negative_bin_array_bitmap??null);
 return {slot:result.context.slot,activeId:int(pair.active_id),binStep:int(pair.bin_step),poolStatus:int(pair.status),expectedBinArrays:indexes.length};
}
export function examine(pool,addresses,result){
 assert(Number.isSafeInteger(result?.context?.slot)&&Array.isArray(result.value)&&result.value.length===addresses.length,'ACCOUNT_CONTEXT');
 const map=new Map(addresses.map((a,i)=>[a,result.value[i]]));
 const pair=decode(map.get(pool),'LbPair'),bitmap=bitmapAddress(pool);
 const ext=map.get(bitmap)?decode(map.get(bitmap),'BinArrayBitmapExtension'):null;
 if(ext)assert(pk(ext.lb_pair)===pool,'BITMAP_POOL');
 const indexes=bitmapIndexes(pair.bin_array_bitmap,ext?.positive_bin_array_bitmap??null,ext?.negative_bin_array_bitmap??null);
 const mintX=pk(pair.token_x_mint),mintY=pk(pair.token_y_mint);
 const expected=indexes.map(index=>({index,address:binAddress(pool,index)}));
 const required=[...new Set([pool,bitmap,mintX,mintY,...expected.map(x=>x.address)])];
 assert(required.length<=400,'SNAPSHOT_ACCOUNT_LIMIT');
 const arrays=[];
 for(const e of expected){
  const a=map.get(e.address);if(!a)continue;
  const ba=decode(a,'BinArray');assert(pk(ba.lb_pair)===pool&&int(ba.index)===e.index&&ba.bins.length===70,'BIN_ARRAY_IDENTITY');
  const version=int(ba.version);assert(version===2||version===3,'BIN_VERSION_UNSUPPORTED');
  arrays.push({...e,version,bins:ba.bins.map((b,i)=>decodeMarketBin(b,e.index*70+i,version))});
 }
 const complete=map.has(bitmap)&&!!map.get(mintX)&&!!map.get(mintY)&&expected.length===arrays.length;
 const chunkSlots=Array.isArray(result.chunkSlots)?result.chunkSlots:null;
 const multiSlot=chunkSlots&&new Set(chunkSlots).size>1;
 return {required,complete,report:{pool,slot:result.context.slot,idlBlob:IDL_BLOB,mintX,mintY,decimalsX:map.get(mintX)?mint(map.get(mintX)):null,decimalsY:map.get(mintY)?mint(map.get(mintY)):null,activeId:int(pair.active_id),binStep:int(pair.bin_step),feeState:feeState(pair),expected:expected.length,decoded:arrays.length,arrays,scope:multiSlot?'BITMAP_MARKED_ARRAYS_CHUNKED_SLOTS':'BITMAP_MARKED_ARRAYS_ONLY',...(multiSlot?{slotRange:[Math.min(...chunkSlots),Math.max(...chunkSlots)]}:{}),exactReplayReady:false}};
}
