import {test} from 'node:test';
import assert from 'node:assert/strict';
import {createPublicKey,createPrivateKey,generateKeyPairSync,verify} from 'node:crypto';
import {KalshiAuth} from '../src/venues/kalshi/auth.js';

test('Kalshi Ed25519 signs exact UTF-8 pre-sign text for PEM, escaped PEM and raw seed',()=>{
  const {privateKey,publicKey}=generateKeyPairSync('ed25519'),pem=String(privateKey.export({format:'pem',type:'pkcs8'})),seed=Buffer.alloc(32,4),rawKey=createPrivateKey({key:Buffer.concat([Buffer.from('302e020100300506032b657004220420','hex'),seed]),format:'der',type:'pkcs8'});
  for(const [secret,pub] of [[pem,publicKey],[pem.replace(/\n/g,'\\n'),publicKey],[seed.toString('base64'),createPublicKey(rawKey)]] as const){
    const h=new KalshiAuth('test',secret).headers('get','/trade-api/v2/portfolio/orders?limit=5',123);
    assert(verify(null,Buffer.from('123GET/trade-api/v2/portfolio/orders','utf8'),pub,Buffer.from(h['KALSHI-ACCESS-SIGNATURE'],'base64')));
  }
  assert.throws(()=>new KalshiAuth('test',String(generateKeyPairSync('ec',{namedCurve:'prime256v1'}).privateKey.export({format:'pem',type:'pkcs8'}))),/unsupported/);
  assert.throws(()=>new KalshiAuth('test','invalid'));
});
