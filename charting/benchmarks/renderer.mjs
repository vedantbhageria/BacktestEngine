const W = 1440, H = 900, STRIDE = 8;
const colors = {
  grid: [0.14, 0.19, 0.25, 1],
  up: [0.23, 0.77, 0.54, 1],
  down: [0.94, 0.33, 0.38, 1]
};
const rects = new Float32Array(100 * 1024 * 2 * STRIDE);
let used = 0;
let histories, full, renderer;
const frame = () => new Promise(resolve => requestAnimationFrame(resolve));
const median = values => quantile(values, 0.5);
function quantile(values, fraction) {
  const ordered = [...values].sort((a,b) => a-b);
  return ordered[Math.floor((ordered.length - 1) * fraction)];
}
function rect(x,y,w,h,color) {
  rects[used++] = x; rects[used++] = y; rects[used++] = w; rects[used++] = h;
  for (let c = 0; c < 4; c++) rects[used++] = color[c];
}
function geometry(workload,t) {
  used = 0;
  const count = workload === 'single' ? 1 : 100, cols = count === 1 ? 1 : 10;
  const panelW = W / cols, panelH = H / cols;
  // Changes cover the same complete pan/zoom path every two seconds.
  const phase = t * Math.PI;
  const zoom = (Math.sin(phase) + 1) / 2;
  const visible = Math.floor(count === 1 ? 220 + 1580 * zoom : 60 + 200 * zoom);
  for (let p = 0; p < count; p++) {
    const bars = count === 1 ? full : histories[p];
    const n = bars.length / 4;
    const offset = Math.floor((n - visible) * (0.5 + 0.45 * Math.cos(phase)));
    const x0 = (p % cols) * panelW + 4, y0 = Math.floor(p / cols) * panelH + 4;
    const width = panelW - 8, height = panelH - 8;
    for (let g = 1; g < 4; g++) rect(x0, y0 + height * g / 4, width, 1, colors.grid);
    let lo = Infinity, hi = -Infinity;
    for (let i = offset; i < offset + visible; i++) {
      hi = Math.max(hi, bars[i * 4 + 1]); lo = Math.min(lo, bars[i * 4 + 2]);
    }
    const scale = (height - 4) / Math.max(hi - lo, 1e-12);
    const step = width / visible, body = Math.max(0.7, step * 0.65);
    for (let i = 0; i < visible; i++) {
      const o = (offset + i) * 4;
      const open = bars[o], high = bars[o+1], low = bars[o+2], close = bars[o+3];
      const color = close >= open ? colors.up : colors.down;
      const x = x0 + (i + 0.5) * step;
      const top = y0 + 2 + (hi - Math.max(open,close)) * scale;
      rect(x - 0.5, y0 + 2 + (hi-high)*scale, 1, Math.max(1, (high-low)*scale), color);
      rect(x - body/2, top, body, Math.max(1, Math.abs(close-open)*scale), color);
    }
  }
  return used / STRIDE;
}
function canvasRenderer(canvas) {
  const ctx = canvas.getContext('2d', {alpha:false});
  const palette = Object.values(colors).map(c => 'rgb(' + c.slice(0,3).map(v=>Math.round(v*255)).join(',') + ')');
  return {
    draw(count) {
      ctx.fillStyle = '#101722';ctx.fillRect(0,0,W,H);
      let previous = -1;
      for (let i=0;i<count;i++) {
        const a=i*STRIDE, r=rects[a+4];
        const style=r<0.18?0:r<0.5?1:2;
        if(previous!==style){ctx.fillStyle=palette[style];previous=style;}
        ctx.fillRect(rects[a],rects[a+1],rects[a+2],rects[a+3]);
      }
    },
    finish() {},
    info: 'Canvas 2D'
  };
}
function glRenderer(canvas) {
  const gl=canvas.getContext('webgl2',{alpha:false,antialias:false,preserveDrawingBuffer:false});
  if(!gl)throw Error('WebGL2 unavailable');
  function shader(type,source) {
    const s=gl.createShader(type);gl.shaderSource(s,source);gl.compileShader(s);
    if(!gl.getShaderParameter(s,gl.COMPILE_STATUS))throw Error(gl.getShaderInfoLog(s));
    return s;
  }
  const vs=shader(gl.VERTEX_SHADER,`#version 300 es
    layout(location=0) in vec4 rect;layout(location=1) in vec4 tint;
    out vec4 color;
    const vec2 corners[6]=vec2[6](vec2(0,0),vec2(1,0),vec2(0,1),vec2(0,1),vec2(1,0),vec2(1,1));
    void main(){vec2 p=rect.xy+corners[gl_VertexID]*rect.zw;
      gl_Position=vec4(p.x/${W}.0*2.-1.,1.-p.y/${H}.0*2.,0.,1.);color=tint;}`);
  const fs=shader(gl.FRAGMENT_SHADER,`#version 300 es
    precision mediump float;in vec4 color;out vec4 pixel;void main(){pixel=color;}`);
  const program=gl.createProgram();gl.attachShader(program,vs);gl.attachShader(program,fs);gl.linkProgram(program);
  if(!gl.getProgramParameter(program,gl.LINK_STATUS))throw Error(gl.getProgramInfoLog(program));
  gl.useProgram(program);
  const buffer=gl.createBuffer();gl.bindBuffer(gl.ARRAY_BUFFER,buffer);gl.bufferData(gl.ARRAY_BUFFER,rects.byteLength,gl.DYNAMIC_DRAW);
  for(let i=0;i<2;i++){gl.enableVertexAttribArray(i);gl.vertexAttribPointer(i,4,gl.FLOAT,false,32,i*16);gl.vertexAttribDivisor(i,1);}
  gl.viewport(0,0,W,H);gl.clearColor(16/255,23/255,34/255,1);
  const ext=gl.getExtension('WEBGL_debug_renderer_info');
  return {
    draw(count){gl.clear(gl.COLOR_BUFFER_BIT);gl.bufferSubData(gl.ARRAY_BUFFER,0,rects,0,count*STRIDE);gl.drawArraysInstanced(gl.TRIANGLES,0,6,count);},
    finish(){gl.finish();},
    info:ext?gl.getParameter(ext.UNMASKED_RENDERER_WEBGL):gl.getParameter(gl.RENDERER)
  };
}
async function gpuRenderer(canvas) {
  if(!navigator.gpu)throw Error('WebGPU unavailable');
  const adapter=await navigator.gpu.requestAdapter({powerPreference:'high-performance'});
  if(!adapter)throw Error('No WebGPU adapter');
  const device=await adapter.requestDevice();
  const context=canvas.getContext('webgpu'), format=navigator.gpu.getPreferredCanvasFormat();
  context.configure({device,format,alphaMode:'opaque'});
  const module=device.createShaderModule({code:`
    struct Out { @builtin(position) pos:vec4f, @location(0) color:vec4f };
    @vertex fn vertex(@builtin(vertex_index) v:u32,@location(0) r:vec4f,@location(1) tint:vec4f)->Out{
      var corners=array<vec2f,6>(vec2f(0,0),vec2f(1,0),vec2f(0,1),vec2f(0,1),vec2f(1,0),vec2f(1,1));
      let p=r.xy+corners[v]*r.zw;var o:Out;
      o.pos=vec4f(p.x/${W}.0*2.-1.,1.-p.y/${H}.0*2.,0.,1.);o.color=tint;return o;
    }
    @fragment fn fragment(i:Out)->@location(0) vec4f{return i.color;}`});
  const pipeline=await device.createRenderPipelineAsync({
    layout:'auto',vertex:{module,entryPoint:'vertex',buffers:[{arrayStride:32,stepMode:'instance',attributes:[
      {shaderLocation:0,offset:0,format:'float32x4'},{shaderLocation:1,offset:16,format:'float32x4'}]}]},
    fragment:{module,entryPoint:'fragment',targets:[{format}]},primitive:{topology:'triangle-list'}
  });
  const buffer=device.createBuffer({size:rects.byteLength,usage:GPUBufferUsage.VERTEX|GPUBufferUsage.COPY_DST});
  const info=adapter.info;
  return {
    draw(count){device.queue.writeBuffer(buffer,0,rects.buffer,0,count*STRIDE*4);
      const encoder=device.createCommandEncoder();
      const pass=encoder.beginRenderPass({colorAttachments:[{view:context.getCurrentTexture().createView(),
        clearValue:{r:16/255,g:23/255,b:34/255,a:1},loadOp:'clear',storeOp:'store'}]});
      pass.setPipeline(pipeline);pass.setVertexBuffer(0,buffer);pass.draw(6,count);pass.end();
      device.queue.submit([encoder.finish()]);
    },
    finish(){return device.queue.onSubmittedWorkDone();},
    info:{vendor:info.vendor,architecture:info.architecture,device:info.device,description:info.description,isFallbackAdapter:info.isFallbackAdapter}
  };
}
window.initialize = async mode => {
  const begin=performance.now();
  const manifest=await (await fetch('./renderer-data/manifest.json')).json();
  const values=await Promise.all(manifest.charts.map(async chart=>{
    const response=await fetch('./renderer-data/'+chart.file);
    return new Float64Array(await response.arrayBuffer());
  }));
  histories=values.slice(0,100);full=values[100];
  const loaded=performance.now();
  const canvas=document.getElementById('chart');
  renderer=mode==='canvas'?canvasRenderer(canvas):mode==='webgl'?glRenderer(canvas):await gpuRenderer(canvas);
  const initialized=performance.now();
  renderer.draw(geometry('single',0));await renderer.finish();await frame();await frame();
  return {datasetLoadMs:loaded-begin,rendererInitMs:initialized-loaded,firstChartMs:performance.now()-initialized,
    totalLoadMs:performance.now()-begin,renderer:renderer.info,series:values.length,rows:values.reduce((s,v)=>s+v.length/4,0)};
};
window.warmUp=async workload=>{
  const start=performance.now();
  while(performance.now()-start<1000){await frame();renderer.draw(geometry(workload,(performance.now()-start)/1000));}
  await renderer.finish();
};
window.benchmark=async(workload,duration)=>{
  const submit=[], intervals=[], counts=[];
  let prior=await frame(), start=prior;
  while(true) {
    const stamp=await frame();
    if(stamp-start>=duration)break;
    intervals.push(stamp-prior);prior=stamp;
    const before=performance.now(), count=geometry(workload,(stamp-start)/1000);
    renderer.draw(count);submit.push(performance.now()-before);counts.push(count);
  }
  await renderer.finish();
  const seconds=(prior-start)/1000;
  return {frames:submit.length,elapsedSeconds:seconds,fps:submit.length/seconds,
    submitMedianMs:median(submit),submitP95Ms:quantile(submit,.95),
    frameMedianMs:median(intervals),frameP95Ms:quantile(intervals,.95),
    slowFrames:intervals.filter(v=>v>20).length,medianRectangles:median(counts)};
};
