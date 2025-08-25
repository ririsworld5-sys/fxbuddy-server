
/**
 * FXBuddy Backend (Render-ready)
 * - Live quotes via provider API (Alpha Vantage default)
 * - REST /api/quotes  -> snapshot
 * - WebSocket /ws     -> broadcast ticks
 * - Daily summary email at 21:00 Asia/Singapore (optional SMTP config)
 */
const express = require('express');
const bodyParser = require('body-parser');
const cors = require('cors');
const axios = require('axios');
const http = require('http');
const WebSocket = require('ws');
const cron = require('node-cron');
const nodemailer = require('nodemailer');
require('dotenv').config();

const app = express();
app.use(cors());
app.use(bodyParser.json());

const PORT = process.env.PORT || 8080;
const TZ = process.env.TZ || 'Asia/Singapore';
process.env.TZ = TZ;

const PROVIDER = process.env.PROVIDER || 'alpha'; // alpha | finnhub | twelve
const API_KEY = process.env.API_KEY || '';

const EMAIL_FROM = process.env.EMAIL_FROM || '';
const SUMMARY_TO = process.env.SUMMARY_TO || '';
const SMTP_HOST  = process.env.SMTP_HOST || '';
const SMTP_PORT  = parseInt(process.env.SMTP_PORT||'587',10);
const SMTP_USER  = process.env.SMTP_USER || '';
const SMTP_PASS  = process.env.SMTP_PASS || '';

let transporter=null;
if (SMTP_HOST){
  transporter = nodemailer.createTransport({
    host: SMTP_HOST, port: SMTP_PORT, secure: SMTP_PORT===465,
    auth: SMTP_USER? {user:SMTP_USER, pass:SMTP_PASS}: undefined
  });
}

const symbols = ['EURUSD','GBPUSD','USDJPY','XAUUSD']; // extend later
let lastQuotes = { EURUSD:null, GBPUSD:null, USDJPY:null, XAUUSD:null };

// Provider fetchers
async function fetchAlpha(symbol){
  const pair = {EURUSD:['EUR','USD'],GBPUSD:['GBP','USD'],USDJPY:['USD','JPY'],XAUUSD:['XAU','USD']}[symbol];
  const url = `https://www.alphavantage.co/query?function=CURRENCY_EXCHANGE_RATE&from_currency=${pair[0]}&to_currency=${pair[1]}&apikey=${API_KEY}`;
  const r = await axios.get(url, {timeout:10000});
  const key='Realtime Currency Exchange Rate';
  const price = parseFloat(r.data[key] && r.data[key]['5. Exchange Rate']);
  return price||null;
}
async function fetchFinnhub(symbol){
  const map={EURUSD:'OANDA:EUR_USD',GBPUSD:'OANDA:GBP_USD',USDJPY:'OANDA:USD_JPY',XAUUSD:'OANDA:XAU_USD'};
  const url=`https://finnhub.io/api/v1/quote?symbol=${map[symbol]}&token=${API_KEY}`;
  const r=await axios.get(url,{timeout:10000}); return r.data && r.data.c;
}
async function fetchTwelve(symbol){
  const map={EURUSD:'EUR/USD',GBPUSD:'GBP/USD',USDJPY:'USD/JPY',XAUUSD:'XAU/USD'};
  const url=`https://api.twelvedata.com/price?symbol=${encodeURIComponent(map[symbol])}&apikey=${API_KEY}`;
  const r=await axios.get(url,{timeout:10000}); return r.data && parseFloat(r.data.price);
}
async function fetchQuote(symbol){
  try{
    if (PROVIDER==='finnhub') return await fetchFinnhub(symbol);
    if (PROVIDER==='twelve')  return await fetchTwelve(symbol);
    return await fetchAlpha(symbol);
  }catch(e){ return null; }
}

// REST snapshot
app.get('/api/quotes', (req,res)=> res.json(lastQuotes));

// WebSocket broadcast
const serverHTTP = http.createServer(app);
const wss = new WebSocket.Server({ server: serverHTTP, path: '/ws' });
function broadcast(obj){ const data=JSON.stringify(obj); wss.clients.forEach(c=>{ if (c.readyState===WebSocket.OPEN) c.send(data); }); }

// Polling loop
async function poll(){
  for (const s of symbols){
    const p = await fetchQuote(s);
    if (p && p !== lastQuotes[s]){ lastQuotes[s]=p; broadcast({symbol:s, price:p, ts:Date.now()}); }
  }
}
setInterval(poll, parseInt(process.env.POLL_MS||'3000',10));

// Daily summary email (optional)
function buildSummary(){ const qs=Object.entries(lastQuotes).map(([k,v])=>`${k}: ${v||'-'}`).join(', '); return `Quotes snapshot at 21:00 ${TZ}: ${qs}`; }
async function sendSummary(){
  if (!transporter || !SUMMARY_TO) return;
  await transporter.sendMail({
    from: EMAIL_FROM, to: SUMMARY_TO,
    subject: 'FXBuddy UAT — Daily Summary', text: buildSummary()
  });
}
cron.schedule('0 21 * * *', sendSummary, { timezone: TZ });

serverHTTP.listen(PORT, ()=> console.log('FXBuddy backend running on', PORT, 'TZ=', TZ));
