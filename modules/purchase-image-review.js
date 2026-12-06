'use strict';
const crypto=require('crypto'),fs=require('fs'),path=require('path');
const {createImageReviewRouter}=require('./image-review');
const {OUTPUT_VIEWS}=require('./image-review-views');
const TYPE={front:'model-front',detail:'detail',angle:'model-side',back:'model-back',product:'front'};
const hash=x=>crypto.createHash('sha256').update(typeof x==='string'||Buffer.isBuffer(x)?x:JSON.stringify(x)).digest('hex');
const fail=message=>Object.assign(new Error(message),{status:409});
function purchaseImageProfile(po,g){
 const group={...g,line:g.line||po.line||''},funky=String(group.line).toLowerCase()==='funky';
 const upper=['shirt','t-shirt','t-shirt hood','sando','hoodie','jacket','top','sweatshirt','sweater'].includes(String(group.productType||'').toLowerCase());
 const womenUpper=upper&&String(group.audience||'').toLowerCase()==='women';
 return funky
  ? {key:'funky',name:'SANKI Funky',summary:'Youthful Indian streetwear catalogue styling with clean sneakers and restrained optional accessories.',defaults:{modelOrigin:'Indian',aesthetic:'Streetwear',shoes:'Minimal white sneakers',tuck:womenUpper?'Tucked in':'Auto',watch:false,chain:'None',capStyle:'None',bagStyle:'None'}}
  : {key:'casuals',name:'SANKI Casuals',summary:'Understated old-money styling with international adult models, limestone setting, loafers and a subtle watch.',defaults:{modelOrigin:'International',aesthetic:'Limestone estate',shoes:'Leather loafers',tuck:womenUpper?'Tucked in':'Auto',watch:true,chain:'None',capStyle:'None',bagStyle:'None'}};
}
function createPurchaseImageReview({root,loadStore,saveStore,newGroupsOf,studioSourceGroup,readPhoto,savePhoto,locked,assertIdle,normalizeStyling,sourceFingerprint,groupKey}){
 const apiBase='/api/purchase-image-review';
 const imageProfile=purchaseImageProfile;
 const effectiveStyle=(po,g)=>{const profile=imageProfile(po,g),group={...g,line:g.line||po.line||''};return normalizeStyling({...((po.imageStyling||{})[g.key]||{}),...profile.defaults},group);};
 const sourceOf=(po,g)=>[['front',g.photoUrl],['back',(po.backRefs||{})[g.key]],['detail',(po.detailRefs||{})[g.key]]].map(([view,url])=>({view,url,photo:readPhoto(url)})).filter(r=>r.photo);
 const sourceState=(po,g)=>hash({g,style:effectiveStyle(po,g),refs:sourceOf(po,g).map(r=>[r.view,hash(r.photo.buf)]),variants:po.lines.filter(l=>requireKey(l,g.key)).map(l=>[l.sku,l.sizeLabel,l.qty,l.photoUrl,l.designName,l.designCode,l.productType,l.audience,l.fit,l.season])});
 const requireKey=(line,key)=>groupKey(line)===key;
 async function catalogue(){
  const store=loadStore(),items=[];
  for(const po of Object.values(store.pos||{}).sort((a,b)=>String(b.createdAt||b.id).localeCompare(String(a.createdAt||a.id)))){
   if(locked(po))continue;
   let row=0;for(const g of await newGroupsOf(store,po)){
    const modelNumber=(row++%6)+1;if(require('../public/purchase-product-profile')(g,false).productOnly)continue;
    if(!g.photoUrl)continue;
    const id=hash([po.id,g.key]).slice(0,32),lines=(po.lines||[]).filter(l=>requireKey(l,g.key));
    const style=effectiveStyle(po,g);
    items.push({id,productId:'purchase:'+po.id+':'+g.key,purchaseId:po.id,purchaseGroupKey:g.key,title:g.designName||g.designCode||g.productType,handle:'',colour:g.colour,category:g.productType,collections:[g.line||po.line||'Unclassified'],genders:[g.audience],publishedAt:po.createdAt||null,shopifyStatus:'Purchase · not posted',stock:0,variants:lines.map((l,n)=>({id:String(n+1),sku:l.sku,size:l.sizeLabel,stock:0})),images:[],fingerprint:sourceState(po,g),sourceGroup:g,sourceOriginals:sourceOf(po,g).map(r=>({id:hash(r.photo.buf),view:r.view,kind:'original',url:apiBase+'/originals/'+id+'/'+r.view})),stylingStandard:{...require('../config/image-styling-standard.json'),profile:imageProfile(po,g),selected:style,modelNumber},sourceMode:'purchase'});
   }
  }
  return items;
 }
 function purchase(item){const s=loadStore(),po=s.pos[item.purchaseId];if(!po||locked(po))throw fail('This purchase is posted or locked. Use website Image Review for later changes.');assertIdle(po,'reviewing purchase images');return{s,po};}
 async function beforeMutation(item){const {po}=purchase(item);if(sourceState(po,item.sourceGroup)!==item.fingerprint)throw fail('Purchase references, styling or sizes changed. Reopen the image review.');}
 async function seedReferences(item,record,directory,req){
  const {po}=purchase(item);if(!['Men','Women','Unisex'].includes(item.sourceGroup.audience))throw fail('Select the product audience in Purchases first.');
  const settings=req.body.styling||{};
  const number=Number(settings.modelNumber||item.stylingStandard.modelNumber);if(!Number.isInteger(number)||number<1||number>6)throw fail('Choose an approved model from 1 to 6.');
  const primaryGender=item.sourceGroup.audience==='Unisex'?settings.primaryGender:item.sourceGroup.audience;
  if(!['Men','Women'].includes(primaryGender))throw fail('Choose the primary model gender for this Unisex product first.');
  item.stylingStandard={...item.stylingStandard,modelNumber:number,primaryGender,pairing:Object.fromEntries(['upperColour','trouserColour','shoeColour'].map(k=>[k,String(settings[k]||'').trim().slice(0,80)]))};
  record.originals=record.originals||[];
  for(const ref of sourceOf(po,item.sourceGroup)){
   const previous=[...record.originals].reverse().find(x=>x.view===ref.view),sha256=hash(ref.photo.buf);
   if(previous&&(!previous.purchaseSource||(previous.purchaseSourceHash||previous.sha256)===sha256))continue;
   const prepared=await require('./procurement-image-source').normalizeSource(ref.photo);const bytes=prepared.buf,meta={format:prepared.format};
   const file=crypto.randomUUID()+'.'+(meta.format==='jpeg'?'jpg':meta.format);fs.mkdirSync(directory,{recursive:true});fs.writeFileSync(path.join(directory,file),bytes,{flag:'wx'});
   record.originals.push({id:crypto.randomUUID(),file,view:ref.view,kind:'original',purchaseSource:true,width:prepared.width,height:prepared.height,purchaseSourceHash:sha256,sha256:hash(bytes),uploadedAt:new Date().toISOString()});
  }
 }
 function onPersist(item,record,event){
  const {s,po}=purchase(item),key=item.purchaseGroupKey;
  po.purchaseImageReview=po.purchaseImageReview||{};
  const job=record.job;
  po.purchaseImageReview[key]={itemId:item.id,status:job?.status||'references',jobId:job?.id||null,reviewRevision:record.revision,sourceFingerprint:sourceFingerprint(item.sourceGroup,(po.backRefs||{})[key]),updatedAt:new Date().toISOString()};
  if(['job-queued','job-requeued','photo:original:front','photo:original:back','photo:original:detail'].includes(event)){
   for(const image of (po.aiImages||{})[key]||[])image.approved=false;
   po.imageStyling=po.imageStyling||{};po.imageStyling[key]=effectiveStyle(po,item.sourceGroup);
  }
  if(event==='job-published'){
   const old=(po.aiImages||{})[key]||[];po.imageReviewHistory=po.imageReviewHistory||[];po.imageReviewHistory.push({key,images:old,jobId:job.id,at:new Date().toISOString()});
   const images=OUTPUT_VIEWS.map(view=>{
    const photo=record.proposals.find(p=>p.view===view&&p.jobId===job.id);if(!photo)throw fail('All five finished views are required.');
    const bytes=fs.readFileSync(path.join(root,'image-review-files',photo.file)),saved=savePhoto(bytes,path.extname(photo.file));
    return{type:TYPE[view],reviewView:view,url:saved.url,approved:true,purchaseReviewJobId:job.id,sourceFingerprint:sourceFingerprint(item.sourceGroup,(po.backRefs||{})[key]),styling:effectiveStyle(po,item.sourceGroup),requestedStyling:effectiveStyle(po,item.sourceGroup),qa:{status:'manual-reviewed',productOnlyVerified:true,manualReview:{by:job.approvedBy,at:job.approvedAt,reason:'Owner approved this exact five-view set in purchase image review.'}}};
   });po.aiImages=po.aiImages||{};po.aiImages[key]=images;
  }
  saveStore(s);
 }
 const router=createImageReviewRouter({root,stateFile:'purchase-image-review.json',apiBase,canAccess:require('./image-review-access').canAccessPurchase,catalogueProvider:catalogue,beforeMutation,seedReferences,onPersist,publishReviewed:async()=>{},validateOutputs:(_item,record)=>{const photos=record.proposals.filter(p=>p.jobId===record.job.id);if(photos.some(p=>Math.abs(p.width/p.height-0.8)>0.01||p.width!==photos[0].width||p.height!==photos[0].height))throw fail('Return all five photos at matching portrait 4:5 pixel dimensions before sending for review.');},packetExtras:(item,job)=>({stylingReferences:['women','men'].filter(g=>g.toLowerCase()===(job.stylingStandard?.primaryGender||'').toLowerCase()).map(name=>{const file=name+'-approved.png',bytes=fs.readFileSync(path.join(__dirname,'../public/image-models',file));return{name,file,sha256:hash(bytes),base64:bytes.toString('base64')};})})});
 // Serve only a source belonging to an actual purchase product, never arbitrary files.
 router.get(apiBase+'/originals/:id/:view',async(req,res)=>{try{const item=(await catalogue()).find(i=>i.id===req.params.id);if(!item)return res.sendStatus(404);const {po}=purchase(item),ref=sourceOf(po,item.sourceGroup).find(r=>r.view===req.params.view);if(!ref)return res.sendStatus(404);res.set('Cache-Control','private, no-store').type(ref.photo.mime).send(ref.photo.buf);}catch(e){res.status(409).json({success:false,error:e.message});}});
 return router;
}
function listingTypes(po,group,legacy){return po.purchaseImageReview?.[group.key]?OUTPUT_VIEWS.map(v=>TYPE[v]):legacy;}
function reviewImages(po,key,images){
 if(!po.purchaseImageReview?.[key])return images;
 const review=po.purchaseImageReview[key];if(review.status!=='published')throw fail('Approve all five images in purchase Image Review before posting this product.');
 return OUTPUT_VIEWS.map(view=>{const image=images.find(i=>i.reviewView===view&&i.purchaseReviewJobId===review.jobId);if(!image)throw fail('An approved purchase image changed. Reopen image review.');return {...image,alt:'SANKI review '+review.jobId+' '+view};});
}
module.exports={createPurchaseImageReview,listingTypes,reviewImages,purchaseImageProfile,TYPE};
