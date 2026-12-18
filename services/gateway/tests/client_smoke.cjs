/* Browser smoke test on temporary databases. Requires Node and Playwright. */
const assert=require('node:assert/strict');
const {spawn}=require('node:child_process');
const fs=require('node:fs/promises');
const path=require('node:path');
const os=require('node:os');
const net=require('node:net');
const {randomUUID}=require('node:crypto');
const {chromium}=require('playwright');

const services=path.resolve(__dirname,'../..');
const sleep=ms=>new Promise(r=>setTimeout(r,ms));
async function getPorts(n) {
  const handles=await Promise.all(Array.from({length:n},()=>new Promise((resolve,reject)=>{
    const server=net.createServer();
    server.once('error',reject);server.listen(0,'127.0.0.1',()=>resolve(server));
  })));
  const ports=handles.map(s=>s.address().port);
  await Promise.all(handles.map(s=>new Promise(resolve=>s.close(resolve))));
  return ports;
}
async function main(){
  const tmp=await fs.mkdtemp(path.join(os.tmpdir(),'minifeed-ui-'));
  const ports=await getPorts(6),procs=[],logs=[];
  const base=i=>'http://127.0.0.1:'+ports[i];
  const preview=process.env.MINIFEED_PREVIEW_DIR;
  let browser;
  async function start(i,folder,module,vars={}){
    const env=Object.fromEntries(Object.entries(process.env).filter(([k])=>!['http_proxy','https_proxy','all_proxy','no_proxy'].includes(k.toLowerCase())));
    Object.assign(env,{NO_PROXY:'127.0.0.1,localhost',RABBITMQ_URL:''},vars);
    const p=spawn(process.env.PYTHON||'python3',['-m','uvicorn',module,'--host','127.0.0.1','--port',String(ports[i]),'--log-level','warning',...(module.endsWith(':create_app')?['--factory']:[])],{cwd:path.join(services,folder),env});
    procs[i]=p;logs[i]='';
    p.stderr.on('data',d=>logs[i]+=d);p.stdout.on('data',d=>logs[i]+=d);
    for(let k=0;k<100;k++){
      if(p.exitCode!==null) throw Error('Service exited '+i+' '+logs[i]);
      try{if((await fetch(base(i)+'/health',{signal:AbortSignal.timeout(300)})).ok)return;}catch{}
      await sleep(120);
    }
    throw Error('Service not ready '+i);
  }
  async function api(route,method='GET',body,token,key){
    const headers={'Content-Type':'application/json'};
    if(token)headers.Authorization='Bearer '+token;
    if(key)headers['Idempotency-Key']=key;
    const r=await fetch(base(5)+route,{method,headers,body:body===undefined?undefined:JSON.stringify(body)});
    const data=await r.json();assert(r.ok,`${route} ${r.status} ${JSON.stringify(data)}`);return data;
  }
  async function seedAccount(username){
    const c={username,password:'demo12345'};
    await api('/register','POST',c);
    return (await api('/login','POST',c)).token;
  }
  try{
    for(let i=0;i<3;i++)await start(i,'storade_node','app.main:app',{DB_PATH:path.join(tmp,'node'+i+'.db')});
    await start(3,'feed_service','feed.main:create_app',{FEED_DB:path.join(tmp,'feed.db'),STORAGE_NODES:[0,1,2].map(base).join(','),HTTP_TIMEOUT:'.4'});
    await start(4,'stats-service','app.main:app',{DB_PATH:path.join(tmp,'stats.db'),ENABLE_TEST_ENDPOINTS:'1'});
    await start(5,'gateway','gateway.main:app',{GATEWAY_DB:path.join(tmp,'gateway.db'),FEED_URL:base(3),STATS_URL:base(4)});
    const a=await seedAccount('universant'),b=await seedAccount('mathstudent'),c=await seedAccount('campus');
    for(let i=0;i<18;i++)await api('/posts','POST',{text:'Запись из студенческого проекта №'+(i+1)},a,randomUUID());
    await api('/posts','POST',{text:'Вечер на Университетской набережной — лучший способ перезагрузиться после долгого дня.'},c,randomUUID());
    await api('/posts','POST',{text:'Завтра встречаемся перед парой, чтобы вместе разобрать алгоритм репликации. Кто с нами?'},b,randomUUID());
    const featured=await api('/posts','POST',{text:'Привет, универсант! Делимся идеями, задаем вопросы и поддерживаем друг друга. Добро пожаловать в MiniFeed.'},a,randomUUID());
    // Демонстрационные счетчики создаются настоящим Stats Service в тестовой БД.
    for(let i=0;i<7;i++){
      const event={eventId:randomUUID(),type:'PostViewed',postId:featured.postId};
      assert((await fetch(base(4)+'/internal/events',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(event)})).ok);
    }
    for(let i=0;i<2;i++){
      const event={eventId:randomUUID(),type:'LikeChanged',postId:featured.postId,userId:'sample'+i,liked:true,version:1};
      assert((await fetch(base(4)+'/internal/events',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(event)})).ok);
    }
    browser=await chromium.launch({executablePath:process.env.CHROMIUM_PATH||'/usr/bin/chromium',headless:true,args:['--no-sandbox']});
    const page=await browser.newPage({viewport:{width:1440,height:1000},deviceScaleFactor:1});
    const errors=[];
    page.on('pageerror',error=>errors.push(String(error)));
    await page.goto(base(5));
    await page.locator('.post-card').first().waitFor();
    assert.equal(await page.locator('#feed-items .post-card').count(),20);
    assert(await page.locator('#guest-composer').isVisible());
    await page.locator('#header-register').click();
    await page.locator('#username').fill('natasha_demo');
    await page.locator('#password').fill('demo12345');
    await page.locator('#auth-submit').click();
    await page.getByText('Аккаунт создан. Войдите с новым паролем.').waitFor();
    await page.locator('#password').fill('demo12345');
    await page.locator('#auth-submit').click();
    await page.locator('#post-form').waitFor();
    await page.locator('#feed-items .post-card').first().waitFor();
    if(preview){
      await fs.mkdir(preview,{recursive:true});
      await page.locator('#toast').waitFor({state:'hidden',timeout:6000});
      await page.screenshot({path:path.join(preview,'minifeed_desktop.png'),animations:'disabled'});
      await page.setViewportSize({width:390,height:844});
      await page.screenshot({path:path.join(preview,'minifeed_mobile.png'),animations:'disabled'});
      await page.setViewportSize({width:1440,height:1000});
    }
    await page.locator('#more-button').click();
    await page.waitForFunction(()=>document.querySelectorAll('#feed-items .post-card').length===21);
    await page.locator(`#feed-items [data-post-id="${featured.postId}"] .open-action`).click();
    await page.locator('#detail-post .post-card').waitFor();
    await page.locator('#detail-post button[aria-label="Поставить лайк"]').click();
    await page.locator('#detail-post button[aria-label="Убрать лайк"]').waitFor();
    await page.locator('#comment-text').fill('Проверочный комментарий браузера.');
    await page.locator('#send-comment').click();
    await page.locator('#comment-items').getByText('Проверочный комментарий браузера.').waitFor();
    const before=await page.locator('#detail-post .post-card').count();
    await page.locator('#refresh-detail').click();
    await page.waitForFunction(()=>!document.querySelector('#refresh-detail').disabled);
    assert.equal(before,1);
    // Проверяем, что два открытия с одним ключом не создают дополнительное событие.
    const gwdb=path.join(tmp,'gateway.db');
    const readViews=async()=>await new Promise((resolve,reject)=>{
      const p=spawn(process.env.PYTHON||'python3',['-c','import sqlite3,sys; print(sqlite3.connect(sys.argv[1]).execute("select count(*) from outbox where json_extract(payload, \'$.type\')=\'PostViewed\'").fetchone()[0])',gwdb]);
      let stdout='';p.stdout.on('data',d=>stdout+=d);p.once('close',code=>code===0?resolve(Number(stdout)):reject(Error('sqlite')));
    });
    assert.equal(await readViews(),1);
    if(preview){await page.locator('#toast').waitFor({state:'hidden',timeout:6000});await page.screenshot({path:path.join(preview,'minifeed_post.png'),animations:'disabled'});}
    await page.locator('[data-close="post-dialog"]').click();
    let firstKey,secondKey,intercepted=false;
    const handler=async route=>{
      if(route.request().method()!=='POST'){await route.continue();return;}
      if(!intercepted){
        intercepted=true;firstKey=route.request().headers()['idempotency-key'];
        const result=await route.fetch();assert.equal(result.status(),201);
        await route.abort('failed');
      }else{
        secondKey=route.request().headers()['idempotency-key'];await route.continue();
      }
    };
    await page.route('**/posts',handler);
    await page.locator('#post-text').fill('Проверка повтора после потери ответа');
    await page.locator('#publish-button').click();
    await page.getByRole('button',{name:'Проверить публикацию'}).waitFor();
    await page.locator('#publish-button').click();
    await page.locator('#feed-items').getByText('Проверка повтора после потери ответа',{exact:true}).waitFor();
    assert.equal(firstKey,secondKey);
    await page.unroute('**/posts',handler);
    // Незавершенная публикация и отмена: имитируем ответы Feed, сохраняя
    // настоящую страницу и проверяя использование исходного UUID.
    let pendingKey, cancellationRequests=0;
    const pendingHandler=async route=>{
      pendingKey=route.request().headers()['idempotency-key'];
      await route.fulfill({status:202,contentType:'application/json',body:JSON.stringify({status:'PENDING',clientOpId:pendingKey,postId:featured.postId})});
    };
    const cancelHandler=async route=>{
      assert.equal(route.request().headers()['idempotency-key'],pendingKey);
      ++cancellationRequests;
      await route.fulfill({status:cancellationRequests===1?202:200,contentType:'application/json',body:JSON.stringify({status:cancellationRequests===1?'COMPENSATING':'CANCELLED',clientOpId:pendingKey,postId:featured.postId})});
    };
    await page.route('**/posts',pendingHandler);
    await page.route('**/posts/cancel',cancelHandler);
    await page.locator('#post-text').fill('Незавершенная публикация для теста отмены');
    await page.locator('#publish-button').click();
    await page.getByRole('button',{name:'Проверить публикацию'}).waitFor();
    assert(await page.locator('#post-text').isDisabled());
    await page.locator('#cancel-publication').click();
    await page.getByRole('button',{name:'Проверить отмену'}).waitFor();
    await page.locator('#publish-button').click();
    await page.getByRole('button',{name:'Опубликовать',exact:false}).waitFor();
    assert.equal(cancellationRequests,2);
    await page.unroute('**/posts',pendingHandler);
    await page.unroute('**/posts/cancel',cancelHandler);
    const f=await api('/feed');assert.equal(f.items.filter(p=>p.text==='Проверка повтора после потери ответа').length,1);
    procs[4].kill('SIGTERM');await new Promise(resolve=>procs[4].once('exit',resolve));
    await page.locator('#refresh-feed').click();
    await page.getByText('Статистика временно недоступна. Лента и публикации работают.').waitFor();
    const width=await page.evaluate(()=>document.documentElement.scrollWidth);
    assert(width<=1440,'horizontal overflow desktop');
    await page.setViewportSize({width:390,height:844});
    assert(await page.evaluate(()=>document.documentElement.scrollWidth)<=390,'horizontal overflow mobile');
    assert.deepEqual(errors,[]);
    console.log('PASS browser: guest feed, registration, login, 20+1 pagination, post, like, comment, view retry, publication retry, UI cancellation states, Stats outage, mobile layout');
  }catch(e){console.error(logs);throw e;}
  finally{
    if(browser)await browser.close();
    for(const p of procs)if(p&&p.exitCode===null&&p.signalCode===null){p.kill('SIGTERM');await new Promise(resolve=>p.once('exit',resolve));}
    await fs.rm(tmp,{recursive:true,force:true});
  }
}
main().catch(e=>{console.error(e);process.exitCode=1;});
