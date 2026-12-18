import test from 'node:test';
import assert from 'node:assert/strict';
import { ApiError, MiniFeedAPI, OperationJournal, publicationState, statistic } from '../gateway/static/api.js';

function storage() {
  const values = new Map();
  return { getItem: key => values.get(key) ?? null, setItem: (key,value) => values.set(key,value) };
}

test('повтор запроса сохраняет UUID и исходный текст, журнал изолирован по пользователям', () => {
  const store = storage();
  let n = 0;
  let journal = new OperationJournal(store, 'alice', () => String(++n));
  const created = journal.begin('post', '', { text: 'пост' });
  assert.equal(journal.begin('post', '', { text: 'другой текст' }).key, created.key);
  assert.deepEqual(journal.pending('post').body, { text: 'пост' });
  journal.update(created, 'PENDING');
  journal = new OperationJournal(store, 'alice', () => String(++n));
  assert.equal(journal.pending('post').status, 'PENDING');
  assert.equal(new OperationJournal(store, 'bob').pending('post'), null);
  journal.finish(created);
  assert.notEqual(journal.begin('post','',{text:'новый'}).key, created.key);
});

test('API передает токен, исходный UUID, курсор и желаемое состояние лайка', async () => {
  const calls = [];
  const api = new MiniFeedAPI({ token: 'token', fetcher: async (path,options) => {
    calls.push({path,options});
    return new Response(JSON.stringify({status:'PENDING'}), {status:202});
  }});
  await api.feed('a+b/c=');
  await api.publish({key:'abc',body:{text:'test'}});
  await api.cancelPublication({key:'abc'});
  await api.like({target:'post1',key:'xyz',body:{liked:false}});
  assert.equal(new URL(calls[0].path,'http://local').searchParams.get('cursor'),'a+b/c=');
  assert.equal(calls[1].options.headers.Authorization,'Bearer token');
  assert.equal(calls[1].options.headers['Idempotency-Key'],'abc');
  assert.equal(calls[2].options.headers['Idempotency-Key'],'abc');
  assert.deepEqual(JSON.parse(calls[3].options.body),{liked:false});
});

test('отмена опубликованного поста возвращает его реальный статус',async () => {
  const api=new MiniFeedAPI({fetcher:async()=>new Response(JSON.stringify({status:'PUBLISHED'}),{status:409})});
  assert.equal(publicationState(await api.cancelPublication({key:'same'}),true),'PUBLISHED');
});

test('отказ сети — ошибка; нет ложного подтверждения',async () => {
  const api=new MiniFeedAPI({fetcher:async()=>{throw new TypeError('network')}});
  await assert.rejects(api.feed(), error=>error instanceof ApiError && error.status===0);
});

test('недоступная статистика отображается прочерком',()=>{
  assert.equal(statistic(null,false),'—');
  assert.equal(statistic(0,true),'0');
  assert.equal(statistic(10,true),'10');
  assert.equal(statistic(10,false),'—');
});
