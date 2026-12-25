// Draws candles and volume bars from one array of pixel positions, with WebGL 2
// or with a 2D canvas when WebGL is unavailable.
export const FIELDS=6; // x, high, low, open, close, volume top

const VERTEX=`#version 300 es
  layout(location=0) in vec3 wick;   // x, high, low
  layout(location=1) in vec3 body;   // open, close, volume top
  uniform vec2 size;
  uniform vec2 widths;               // wick, body
  uniform float floorY;
  uniform vec3 up, down;
  out vec4 color;
  const vec2 corners[6]=vec2[6](vec2(0,0),vec2(1,0),vec2(0,1),vec2(0,1),vec2(1,0),vec2(1,1));
  void main(){
    int shape=gl_VertexID/6;
    vec2 corner=corners[gl_VertexID%6];
    float width=shape==0?widths.x:widths.y;
    float top=shape==0?wick.y:shape==1?min(body.x,body.y):body.z;
    float bottom=shape==0?wick.z:shape==1?max(body.x,body.y):floorY;
    vec2 p=vec2(wick.x-width/2.+corner.x*width,top+corner.y*max(shape==2?0.:1.,bottom-top));
    gl_Position=vec4(p.x/size.x*2.-1.,1.-p.y/size.y*2.,0.,1.);
    color=vec4(body.y<=body.x?up:down,shape==2?.35:1.);
  }`;
const FRAGMENT=`#version 300 es
  precision mediump float;
  in vec4 color; out vec4 pixel;
  void main(){pixel=vec4(color.rgb*color.a,color.a);}`;

const rgb=hex=>[1,3,5].map(at=>parseInt(hex.slice(at,at+2),16)/255);

function compile(gl,kind,source){
  const shader=gl.createShader(kind);
  gl.shaderSource(shader,source);gl.compileShader(shader);
  if(!gl.getShaderParameter(shader,gl.COMPILE_STATUS)&&!gl.isContextLost())throw Error(gl.getShaderInfoLog(shader));
  return shader;
}

export class CandleRenderer{
  constructor(canvas,colors,metrics,redraw){
    this.canvas=canvas;this.colors=colors;this.metrics=metrics;
    canvas.addEventListener("webglcontextlost",event=>{event.preventDefault();this.gl=null;redraw();});
    canvas.addEventListener("webglcontextrestored",()=>{this.start();redraw();});
    this.start();
  }
  get name(){return this.gl?"WebGL 2":"Canvas";}
  start(){
    try{
      const gl=this.canvas.getContext("webgl2",{alpha:true,antialias:false,premultipliedAlpha:true});
      if(!gl)throw Error("WebGL 2 unavailable");
      const program=gl.createProgram();
      gl.attachShader(program,compile(gl,gl.VERTEX_SHADER,VERTEX));
      gl.attachShader(program,compile(gl,gl.FRAGMENT_SHADER,FRAGMENT));
      gl.linkProgram(program);
      if(!gl.getProgramParameter(program,gl.LINK_STATUS))throw Error(gl.getProgramInfoLog(program));
      gl.useProgram(program);
      this.at=Object.fromEntries(["size","widths","floorY","up","down"].map(name=>[name,gl.getUniformLocation(program,name)]));
      gl.uniform3fv(this.at.up,rgb(this.colors.up));gl.uniform3fv(this.at.down,rgb(this.colors.down));
      gl.enable(gl.BLEND);gl.blendFunc(gl.ONE,gl.ONE_MINUS_SRC_ALPHA);gl.enable(gl.SCISSOR_TEST);
      gl.bindBuffer(gl.ARRAY_BUFFER,gl.createBuffer());
      for(let i=0;i<2;i++){
        gl.enableVertexAttribArray(i);gl.vertexAttribDivisor(i,1);
        gl.vertexAttribPointer(i,3,gl.FLOAT,false,FIELDS*4,i*12);
      }
      this.gl=gl;
    }catch(error){this.gl=null;console.warn("Drawing candles without WebGL:",error.message);}
  }
  /** `context` is the 2D layer above, used only without WebGL. */
  draw(context,{w,h,dpr},plot,width,values,count){
    const wick=Math.min(1,Math.max(.6,width));
    const gl=this.gl;
    if(!gl){this.drawCanvas(context,plot,width,wick,values,count);return;}
    gl.viewport(0,0,this.canvas.width,this.canvas.height);
    gl.scissor(0,0,this.canvas.width,this.canvas.height);
    gl.clearColor(0,0,0,0);gl.clear(gl.COLOR_BUFFER_BIT);
    gl.scissor(Math.round(plot.left*dpr),Math.round((h-plot.floor)*dpr),
      Math.max(0,Math.round((plot.right-plot.left)*dpr)),Math.max(0,Math.round((plot.floor-plot.top)*dpr)));
    gl.uniform2f(this.at.size,w,h);gl.uniform2f(this.at.widths,wick,width);gl.uniform1f(this.at.floorY,plot.floor);
    gl.bufferData(gl.ARRAY_BUFFER,values,gl.STREAM_DRAW,0,count*FIELDS);
    gl.drawArraysInstanced(gl.TRIANGLES,0,18,count);
    this.metrics.gpuDraws++;this.metrics.uploadedBytes+=count*FIELDS*4;
  }
  drawCanvas(context,plot,width,wick,values,count){
    for(const up of [true,false]){
      const candles=new Path2D(), volumes=new Path2D();
      for(let i=0;i<count;i++){
        const [x,high,low,open,close,volume]=values.subarray(i*FIELDS,(i+1)*FIELDS);
        if((close<=open)!==up)continue;
        candles.rect(x-wick/2,high,wick,Math.max(1,low-high));
        candles.rect(x-width/2,Math.min(open,close),width,Math.max(1,Math.abs(open-close)));
        volumes.rect(x-width/2,volume,width,plot.floor-volume);
      }
      context.fillStyle=up?this.colors.up:this.colors.down;
      context.fill(candles);
      context.globalAlpha=.35;context.fill(volumes);context.globalAlpha=1;
    }
  }
  destroy(){this.gl?.getExtension("WEBGL_lose_context")?.loseContext();this.gl=null;}
}
