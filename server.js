const http = require('node:http');
const { WebSocketServer } = require('ws');
const { randomUUID } = require('node:crypto');
const server = http.createServer((req,res) => {
  res.writeHead(req.url === '/' || req.url === '/health' ? 200 : 404, {'Content-Type':'application/json'});
  res.end(JSON.stringify({service:'Acessola',status:'online'}));
});
const wss = new WebSocketServer({server,maxPayload:16384});
const devices = new Map();
function send(ws,data){if(ws.readyState===1)ws.send(JSON.stringify(data));}
wss.on('connection', ws => {
  if(devices.size >= 1000){ws.close(1013);return;}
  const id = randomUUID();
  devices.set(id,ws);
  ws.alive=true;
  send(ws,{type:'welcome',sessionId:id});
  ws.on('pong',()=>ws.alive=true);
  ws.on('error',()=>{});
  ws.on('message', raw=>{
    try {
      const msg=JSON.parse(raw.toString());
      if(msg.type==='ping')send(ws,{type:'pong'});
      else send(ws,{type:'error',message:'Unsupported message'});
    } catch {send(ws,{type:'error',message:'Invalid JSON'});}
  });
  ws.on('close',()=>devices.delete(id));
});
setInterval(()=>{
  for(const ws of devices.values()){
    if(!ws.alive){ws.terminate();continue;}
    ws.alive=false;ws.ping();
  }
},30000).unref();
server.listen(process.env.PORT || 3000,'0.0.0.0');
