from pathlib import Path

p = Path("ui/login_3d_scene.html")
s = p.read_text(encoding="utf-8")

css = """
#insights{position:absolute;left:50%;top:13%;transform:translateX(-50%);width:min(660px,72%);display:grid;grid-template-columns:repeat(4,1fr);gap:9px;pointer-events:none}
.metric{background:rgba(5,20,42,.84);border:1px solid rgba(65,210,255,.42);border-radius:10px;padding:10px;color:#dff8ff;box-shadow:0 0 22px #0877a522}
.metric small{display:block;color:#7fb9d7;font-size:9px;letter-spacing:1px}
.metric strong{display:block;font-size:19px;margin-top:5px}
#insight-title{position:absolute;top:8%;left:50%;transform:translateX(-50%);color:#8ceaff;font-size:11px;letter-spacing:3px;white-space:nowrap}
#demo-hint{position:absolute;right:18px;bottom:20px;color:#8ebbd5;font-size:10px}
@media(max-width:700px){
 #brand{top:10px;left:10px;font-size:9px;letter-spacing:1px}
 #stage{top:32px;right:10px;font-size:8px}
 #caption{bottom:12px;left:10px;font-size:10px}
 #insights{top:12%;width:94%;gap:5px}
 .metric{padding:6px;border-radius:7px}
 .metric small{font-size:7px}
 .metric strong{font-size:13px}
 #insight-title{top:7%;font-size:9px;letter-spacing:1px}
}
"""

s = s.replace("</style>", css + "\n</style>", 1)

html = """
<div id="insight-title">LIVE BUSINESS INTELLIGENCE</div>
<div id="insights">
 <div class="metric"><small>RECORDS PROCESSED</small><strong id="kpi-records">24,850</strong></div>
 <div class="metric"><small>DATA QUALITY</small><strong id="kpi-quality">98.6%</strong></div>
 <div class="metric"><small>PIPELINE STATUS</small><strong id="kpi-status">SUCCESS</strong></div>
 <div class="metric"><small>TIME SAVED</small><strong id="kpi-time">72%</strong></div>
</div>
<div id="demo-hint">BRONZE → SILVER → GOLD</div>
"""

s = s.replace('<canvas id="scene"></canvas>', html + '\n<canvas id="scene"></canvas>', 1)

js = """
// Cinematic workstation details: keyboard, coffee and animated steam.
const keyboard= new THREE.Group();
const keyMat=material(0x172d48,.65,.3);
box(1.65,.07,.48,-.65,1.17,.35,keyMat);
for(let row=0;row<3;row++){
 for(let col=0;col<12;col++){
  const k=new THREE.Mesh(new THREE.BoxGeometry(.095,.025,.09),
    material(0x56bde5,.35,.3));
  k.position.set(-1.42+col*.14,1.22,.19+row*.12);
  keyboard.add(k);
 }
}
scene.add(keyboard);

// Coffee cup beside the keyboard.
const cupMat=material(0xd9e8f4,.15,.22);
const cup=new THREE.Mesh(new THREE.CylinderGeometry(.13,.105,.24,24),cupMat);
cup.position.set(1.45,1.25,.35);scene.add(cup);
const coffee=new THREE.Mesh(new THREE.CircleGeometry(.105,24),
 material(0x382017,.1,.2));
coffee.rotation.x=-Math.PI/2;coffee.position.set(1.45,1.374,.35);scene.add(coffee);
const handle=new THREE.Mesh(new THREE.TorusGeometry(.09,.025,8,20,Math.PI),
 cupMat);
handle.position.set(1.57,1.26,.35);handle.rotation.z=Math.PI/2;scene.add(handle);

// Steam particles rising from the coffee.
const steam=[];
for(let i=0;i<9;i++){
 const m=new THREE.Mesh(new THREE.SphereGeometry(.018,8,8),
 new THREE.MeshBasicMaterial({color:0xc9eaff,transparent:true,opacity:.3}));
 scene.add(m);
 steam.push({mesh:m,phase:i*.7});
}

// Add labels directly to the glass panels.
function label(parent,text,x,y,color="#8ceaff",size=42){
 const c=document.createElement("canvas");
 c.width=512;c.height=100;
 const ctx=c.getContext("2d");
 ctx.font="bold "+size+"px Arial";
 ctx.fillStyle=color;ctx.textAlign="center";
 ctx.fillText(text,256,65);
 const tex=new THREE.CanvasTexture(c);
 const sprite=new THREE.Sprite(new THREE.SpriteMaterial({map:tex,transparent:true}));
 sprite.scale.set(1.65,.32,1);sprite.position.set(x,y,.08);
 parent.add(sprite);
}
label(left,"INPUT DATA",0,.58);
label(middle,"PROCESSING",0,.7);
label(right,"INSIGHTS",0,.58);

// Animated chart line and bars on the insight screen.
const insightBars=[];
for(let i=0;i<7;i++){
 const h=.18+Math.random()*.55;
 const b=new THREE.Mesh(new THREE.BoxGeometry(.12,h,.035),
 material(0x45e4bd,.35,.2));
 b.position.set(-.52+i*.17,-.38+h/2,.08);
 right.add(b);insightBars.push({bar:b,base:h,phase:i*.8});
}

// Procedural typing motion using the existing character rig.
let typingBones={};
let typingRest={};
function setupTyping(){
 if(!character)return;
 character.traverse(o=>{
  if(o.isBone && /UpperArm|LowerArm|Hand|Spine|Chest|Head/i.test(o.name)){
   typingBones[o.name]=o;
   typingRest[o.name]=o.rotation.clone();
  }
 });
}
function animateTyping(t){
 for(const [name,b] of Object.entries(typingBones)){
  const r=typingRest[name];
  if(!r)continue;
  const wave=Math.sin(t*11+(name.includes("_L")?0:1));
  if(name.includes("UpperArm")) b.rotation.x=r.x+0.12+wave*.035;
  else if(name.includes("LowerArm")) b.rotation.x=r.x-0.22+wave*.09;
  else if(name.includes("Hand")) b.rotation.x=r.x+wave*.12;
  else if(name==="Head") b.rotation.y=r.y+Math.sin(t*.7)*.035;
 }
}
"""

s = s.replace("const clock=new THREE.Clock();", js + "\nconst clock=new THREE.Clock();", 1)
s = s.replace("if(mixer)mixer.update(dt);",
"""if(mixer)mixer.update(dt);
 if(character && !Object.keys(typingBones).length)setupTyping();
 animateTyping(elapsed);
 steam.forEach((p,i)=>{
  const y=(elapsed*.32+p.phase)%1;
  p.mesh.position.set(1.45+Math.sin(elapsed*2+i)*.035,1.42+y*.65,.35);
  p.mesh.material.opacity=(1-y)*.32;
 });
 insightBars.forEach((p,i)=>{
  const h=.18+p.base*.45+Math.sin(elapsed*1.5+p.phase)*.09;
  p.bar.scale.y=h/p.base;
  p.bar.position.y=-.38+h/2;
 });
 const records=24850+Math.floor(elapsed*37)%5000;
 document.querySelector('#kpi-records').textContent=records.toLocaleString();
 document.querySelector('#kpi-quality').textContent=(98.2+Math.sin(elapsed*.4)*.4).toFixed(1)+'%';""", 1)

p.write_text(s, encoding="utf-8")
print("Cinematic scene enhancements inserted.")
