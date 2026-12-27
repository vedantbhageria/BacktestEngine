// Text for numbers, prices and times, and table rows made of it. Formatters are
// reused because creating one costs more than drawing a chart row.
const numbers=[];
export function number(value,digits=2){
  numbers[digits]??=new Intl.NumberFormat("en-US",{minimumFractionDigits:digits,maximumFractionDigits:digits});
  return numbers[digits].format(value);
}
export const whole=value=>number(value,0);
export function price(value){
  const size=Math.abs(value);
  return number(value,size<1?6:size<100?4:2);
}
export const signed=(value,digits=2)=>(value>=0?"+":"")+number(value,digits);
/** 0.1 becomes "0.1%", with no trailing zeros. */
export const percent=value=>Number(value.toFixed(6))+"%";
export const date=ms=>new Date(ms).toISOString().slice(0,10);
export const stamp=ms=>new Date(ms).toISOString().slice(5,16).replace("T"," ");
export const clock=ms=>new Date(ms).toISOString().slice(11,16);
export const FILL_AT={next_open:"Next candle open",next_close:"Next candle close",same_close:"Same candle close"};

export function tableRow(cells){
  const tr=document.createElement("tr");
  for(const cell of cells)tr.insertCell().textContent=cell;
  return tr;
}
