// Metered, explicitly started PO generation. Every retry is separately confirmed.
const IMAGE_TYPES = ['front', 'back', 'alternate', 'female', 'male', 'model-front', 'model-side', 'model-side-female', 'model-side-male', 'detail'];
const productProfile = require('../public/purchase-product-profile');
const SEO_FIELDS = ['displayName', 'title', 'metaTitle', 'metaDescription', 'imageAlt', 'bodyHtml'];
const UPPER_TYPES = new Set(['shirt','t-shirt','t-shirt hood','sando','hoodie','jacket','top','sweatshirt','sweater']);
const LOWER_TYPES = new Set(['jeans','trouser','trousers','lower','lowers','shorts','jogger','jorts','denim joggers','cargo','skirt']);
const UPPER_PAIRS = ['Auto','Baggy trousers','Straight trousers','Tailored trousers'];
const FUNKY_UPPER_PAIRS = [...UPPER_PAIRS,'Jeans','Shorts'];
const LOWER_PAIRS = ['Auto','Plain white tee','Plain black tee','Button-up shirt'];
const AESTHETICS = ['Auto','Limestone estate','Minimal','Streetwear','Editorial'];
const SHOES = ['Auto','Leather loafers','Minimal white sneakers','Ballet flats','Classic heels'];
const CAPS = ['None','Classic linen cap','Refined baker-boy cap'];
const BAGS = ['None','Gender-matched bag','Structured handbag','Minimal sling bag'];
const BAG_COLOURS = ['Auto','Beige','Tan','Ivory','Brown','Black'];
const COMPLEXIONS = ['Fair','Medium','Deep'];
const MODEL_ORIGINS = ['Indian','International'];
const UPPER_FITS = ['Auto','Fitted','Normal fit','Boxy / relaxed','Oversized','Slim fit'];
const LOWER_FITS = ['Auto','Shorts / half','Three-quarter (3/4)','Ankle length','Full length'];

function garmentCategory(group) {
  const type=String(group.productType||'').toLowerCase();
  return UPPER_TYPES.has(type)?'upper':LOWER_TYPES.has(type)?'lower':'other';
}

function normalizeStyling(input,group) {
  const value=input && typeof input==='object' && !Array.isArray(input)?input:{};
  const category=garmentCategory(group);
  const casuals=String(group.line||group.collection||'').toLowerCase().includes('casual');
  const pairs=category==='upper'?(casuals?UPPER_PAIRS:FUNKY_UPPER_PAIRS):category==='lower'?LOWER_PAIRS:['Auto'];
  const choice=(raw,allowed,fallback)=>allowed.includes(raw)?raw:fallback;
  return {
    fit:choice(value.fit,category==='upper'?UPPER_FITS:category==='lower'?LOWER_FITS:['Auto'],'Auto'),
    pair:choice(value.pair,pairs,'Auto'),
    aesthetic:choice(value.aesthetic,AESTHETICS,'Auto'),
    tuck:choice(value.tuck,['Auto','Tucked in','Untucked'],'Auto'),
    chain:choice(value.chain,['None','Silver chain','Gold chain'],'None'),
    shoes:choice(value.shoes,SHOES,'Auto'),
    femaleComplexion:choice(value.femaleComplexion,COMPLEXIONS,'Fair'),
    maleComplexion:choice(value.maleComplexion,COMPLEXIONS,'Fair'),
    modelOrigin:choice(value.modelOrigin,MODEL_ORIGINS,'Indian'),
    capStyle:choice(value.capStyle,CAPS,value.cap===true?'Classic linen cap':'None'),
    bagStyle:choice(value.bagStyle,BAGS,value.bag===true?(String(group.audience).toLowerCase()==='men'?'Minimal sling bag':'Structured handbag'):'None'),
    bagColour:choice(value.bagColour,BAG_COLOURS,'Auto'),
    sunglasses:value.sunglasses===true,watch:value.watch===true
  };
}

const MODEL_VIEWS = ['female','male','model-front','model-back','model-side','model-side-female','model-side-male'];
function stylingChanges(saved,current,group,type) {
  if(!MODEL_VIEWS.includes(type))return [];
  const before=normalizeStyling(saved,group),after=normalizeStyling(current,group);
  const female=type==='female'||type==='model-side-female'||!['male','model-side-male'].includes(type)&&group.audience!=='Men';
  return Object.keys(after).filter(field=>field!==(female?'maleComplexion':'femaleComplexion')&&
    !(field==='bagColour'&&before.bagStyle==='None'&&after.bagStyle==='None')&&before[field]!==after[field])
    .map(field=>({field,before:before[field],after:after[field]}));
}

function stylingPrompt(group,styling) {
  const style=normalizeStyling(styling,group),category=garmentCategory(group);
  const casuals=String(group.line||group.collection||'').toLowerCase().includes('casual');
  const pair=style.pair==='Auto'
    ? category==='upper'?(casuals?'tailored neutral trousers that do not compete with the featured upper garment':'complementary neutral bottoms that do not compete with the featured upper garment')
      :category==='lower'?'a simple neutral shirt or T-shirt that keeps the featured bottom garment visible'
      :'simple neutral supporting clothing'
    :style.pair.toLowerCase();
  const extras=[];
  if(style.chain!=='None')extras.push(style.chain.toLowerCase());
  if(style.capStyle!=='None')extras.push(style.capStyle.toLowerCase());
  if(style.sunglasses)extras.push('elegant understated sunglasses');
  if(style.watch)extras.push('a watch');
  if(style.bagStyle!=='None'){
    const colour=style.bagColour==='Auto'
      ? (casuals?'beige or tan':'outfit-matching muted')
      :style.bagColour.toLowerCase();
    extras.push(`${colour} ${style.bagStyle.toLowerCase()}`);
  }
  const bagRule=style.bagStyle!=='None'&&style.bagColour==='Auto'&&casuals?'For a light ivory-and-beige outfit, the bag must be beige or tan, never black.':'';
  const aesthetic=style.aesthetic==='Auto'?(casuals?'global old-money, quiet luxury':'clean, restrained catalogue'):style.aesthetic.toLowerCase();
  const shoes=style.shoes==='Auto'?'subtle classic shoes appropriate to the outfit':style.shoes.toLowerCase();
  // Purchase labels can be wrong. In particular, an internal "muscle fit"
  // T-shirt may actually be a loose knit in the reference photograph.
  const selectedFit=style.fit;
  const fitRule=category!=='upper'
    ? 'Keep the featured garment cut and length faithful to the original reference.'
    :selectedFit==='Fitted'||selectedFit==='Slim fit'
      ? `Use a ${selectedFit.toLowerCase()} silhouette ONLY if the original garment visibly has that construction. If the reference has a loose, boxy or dropped-shoulder cut, retain that actual cut instead; do not tighten, shorten or change the original to satisfy this styling choice.`
      :selectedFit==='Oversized'||selectedFit==='Boxy / relaxed'
        ? `Use the selected ${selectedFit.toLowerCase()} cut ONLY if the original garment supports it; otherwise preserve the actual seams and proportions visible in the reference.`
        :selectedFit==='Normal fit'?'Use a regular fit only if the reference supports it; preserve any real dropped shoulders or loose cut.':'Match the garment silhouette and shoulder seams visible in the reference; do not infer a fit from purchase labels.';
  const pairingRule=category==='lower'
    ? `The featured garment is the LOWER garment from the original photo. ${style.pair==='Auto'?'Use a simple neutral supporting top.':`Use the selected ${style.pair.toLowerCase()} only as the supporting top.`} Never replace, redesign or evaluate the featured lower garment as supporting clothing. `
    :style.pair==='Straight trousers'?'The supporting trousers have a visibly straight leg from knee to hem; their colour may be ivory, cream, beige, tan or another quiet neutral. ':style.pair==='Baggy trousers'?'The supporting trousers have a visibly generous, baggy leg; do not turn them into straight or narrow trousers. ':'';
  const shoeRule=style.shoes==='Leather loafers'?'Show classic loafer-shaped shoes, preferably dark brown or black; shoe colour is not the shoe type. ':'';
  return `Style the model with ${pair}, ${shoes} and ${aesthetic} styling. ${pairingRule}${shoeRule}${fitRule} ${style.tuck==='Auto'?'Keep the featured garment unobstructed.':`Wear the top ${style.tuck.toLowerCase()}; make the waist/hem visible enough to verify that choice.`} ${extras.length?`Add only ${extras.join(', ')} when they do not hide the product. `:'No visible jewellery, hats, sunglasses, watches or bags. '}${bagRule} Supporting garments and accessories must never obscure or change the featured item.`;
}

function pilotTypes(group,hasBackReference=false) {
  return productProfile(group, hasBackReference).views;
}

function castDescription(group,gender,styling) {
  const key=String(group.designCode||group.key||group.designName||'SANKI');
  let hash=0;for(const char of key)hash=(hash*31+char.charCodeAt(0))>>>0;
  const style=normalizeStyling(styling,group);
  const tone=gender==='female'?style.femaleComplexion:style.maleComplexion;
  const skin={Fair:'fair, light complexion (not medium or deep)',Medium:'medium brown complexion',Deep:'deep brown complexion'}[tone];
  const women=['dark hair in a neat low bun','dark shoulder-length wavy hair'];
  const men=['neatly styled short dark hair','short textured dark hair'];
  const origin=style.modelOrigin==='Indian'?'Indian':'international non-Indian';
  return `adult ${origin} ${gender==='female'?'woman':'man'} with ${skin} and ${(gender==='female'?women:men)[hash%2]}`;
}

function isWinter(group) {
  return /^winter$/i.test(String(group.season||'')) || /^(?:hoodie|sweatshirt|sweater|cardigan|pullover|jacket|coat)$/i.test(String(group.productType||''));
}

function retailFacts(group) {
  const women=String(group.audience||'').toLowerCase()==='women';
  const womenTop=women&&!isWinter(group);
  const rawType=String(group.productType||'').trim();
  const rawFit=String(group.fit||'').trim();
  return {
    productType:womenTop && /^t[ -]?shirt(?: hood)?$/i.test(rawType)?(/ hood$/i.test(rawType)?'Hooded Top':'Top'):rawType,
    fit:productProfile(group).productOnly || womenTop && /^muscle\s*fit$/i.test(rawFit)?'':rawFit
  };
}

function seoCopyNeedsReview(seo,group) {
  const copy=[seo.displayName,seo.title,seo.metaTitle,seo.metaDescription,seo.imageAlt,seo.bodyHtml,...(seo.tags||[])].join(' ');
  if(String(group.audience||'').toLowerCase()==='women'&&!isWinter(group) && (/\bmuscle\s*fit\b/i.test(copy)||/\b(?<!polo\s)t[ -]?shirts?\b/i.test(copy)))return true;
  if(/^(?:sanki\s+)?casuals?$/i.test(String(seo.displayName||'').trim()))return true;
  return false;
}

function imagePrompt(group, type, styling, hasContinuityReference=false) {
  if (productProfile(group).productOnly) return accessoryPrompt(group, type);
  // Do not feed unverified category or fit labels to the image model. They can
  // anchor an edit to a T-shirt even when the uploaded reference is a sweater.
  const featuredCategory=garmentCategory(group);
  const construction=featuredCategory==='lower'
    ? 'The featured product is the LOWER garment visible in the reference, not the supporting top. Reproduce its waistband, rise, hip and leg silhouette, length, hem, visible seams, colour, pattern and surface texture. Never substitute a shirt, top or jacket for the lower garment, add a matching top, or turn it into a coordinated set.'
    : featuredCategory==='upper'?'First inspect it and reproduce the same garment category and construction: neckline/collar, sleeve length, shoulder seams, silhouette, hem, colour, pattern and visible knit or surface texture. Preserve every one of those visible details exactly: never change a long sleeve to a short sleeve, alter the neckline, substitute a different garment category, or make a loose garment slim.'
    : 'Identify the featured item in the original and reproduce its visible shape, construction, proportions, colour, pattern and texture. Preserve an actual set only if that set is the featured product in the reference; do not invent extra items.';
  const common = `The ORIGINAL PRODUCT PHOTO is the sole authority for the featured garment. ${construction} Preserve all visible details and proportions exactly, including existing printed artwork, logos and lettering on the garment. Ignore any contradictory purchase title, product type or fit setting; do not guess unseen details. Change only the setting, pose and supporting outfit, never the featured garment. Do not invent a logo, fabric composition, unseen back, pockets or details. One featured product, no collage, added captions or added watermark.`;
  const productOnly='Isolate ONLY the featured product from the original reference. Remove the person, skin, other clothing, accessories, packaging and source background. No supporting outfit or invented matching garment; no visible mannequin or body parts. Show the complete product with even margins. ';
  if (type === 'front') return `Create a clean, photorealistic product-only front catalogue photo on a warm ivory studio background. ${productOnly}${String(group.audience).toLowerCase()==='women'&&featuredCategory==='upper'?'Show the original silhouette of the fully opaque garment on an invisible female-form mannequin, with no visible skin or mannequin parts; do not add bust shaping or make a loose garment fitted. ':''}${common}`;
  if (type === 'back') return `Create a clean, photorealistic product-only BACK catalogue photo on a warm ivory studio background. The reference is a real photo of the back of this garment. Preserve only details actually visible in that back reference; do not copy front artwork onto the back or invent unseen details. ${productOnly}${common}`;
  if (type === 'detail') return `Create a photorealistic close-up detail photo of the garment's FRONT, showing only details clearly visible in the reference. No model or invented stitching, labels or fabric composition. ${common}`;
  const gender=type==='female'||type==='model-side-female'?'female':type==='male'||type==='model-side-male'?'male':String(group.audience).toLowerCase()==='women'?'female':'male';
  const genderGuard=gender==='female'
    ?'Show one adult woman in a fully clothed catalogue outfit.'
    :'Show one adult man in a fully clothed catalogue outfit.';
  const cast=castDescription(group,gender,styling);
  const setting=String(group.line||group.collection||'').toLowerCase().includes('casual')?'pale limestone colonnade of a refined heritage estate, natural daylight, understated global old-money mood':'restrained neutral editorial setting';
  const isThreeQuarter=type==='model-side'||type.startsWith('model-side-');
  const angle=isThreeQuarter?'full-body three-quarter-angle':'front-facing full-body';
  const poseInstruction=isThreeQuarter?'Turn the model approximately 45 degrees toward the camera. Keep the head and shoes visible; this is a three-quarter ANGLE, not a three-quarter-length crop. Keep the unseen back out of view.':'Face the camera and show the full outfit from head to shoes.';
  const resolvedStyle=normalizeStyling(styling,group);
  if(resolvedStyle.bagStyle==='Gender-matched bag')resolvedStyle.bagStyle=gender==='female'?'Structured handbag':'Minimal sling bag';
  const category=garmentCategory(group);
  const continuity=isThreeQuarter?(hasContinuityReference?`The FIRST reference image shows the matching front model photograph: use that exact person, featured garment, supporting outfit, shoes, accessories and location as a visual continuity anchor. The SECOND reference is the ORIGINAL PRODUCT PHOTO and overrides the first if the featured ${category==='lower'?'lower':'upper'} garment was altered in that model photo. Rotate the same model to a 45-degree pose; do not change the featured garment or add another outfit. Neither reference image should appear as a separate panel in the output.`:'Maintain the same model identity, featured garment, supporting outfit and location as the separate matching front photo. Do not include that front photo in this output.'):'One model only, in one pose; do not create a before-and-after layout.';
  const artDirection=String(group.line||group.collection||'').toLowerCase().includes('casual')?'understated international old-money fashion editorial, natural daylight, refined stone architecture, quiet ivory and beige supporting palette, no loud props':'restrained editorial fashion photography that keeps the real product as the hero';
  return `Create exactly ONE photorealistic ${angle} photograph of ONE ${cast} wearing this exact garment. ${genderGuard} Art direction: ${artDirection}. ${poseInstruction} The output is a single continuous full-frame scene with one camera view and one pose, not two photos. Never make a split image, side-by-side comparison, diptych, triptych, collage, contact sheet, inset, second panel, mirrored figure or duplicated person. Follow the saved outfit styling only where it does not contradict the actual featured garment in the original photo: ${stylingPrompt(group,resolvedStyle)} Keep the garment fully visible and face unobstructed, in the ${setting}. ${continuity} Do not invent unseen garment details. ${common}`;
}

function accessoryPrompt(group, type) {
  if (!['front','back','alternate','detail'].includes(type)) throw new Error('This accessory uses product-only views; model photographs are not supported.');
  const kind = productProfile(group).kind;
  const identity = {
    perfume:'Preserve the exact bottle shape, glass colour, liquid appearance, cap, label, brand marks and readable printed wording. Keep its original packaging when it is shown as part of this product. Never invent scent notes, volume, ingredients or label text.',
    belt:'Preserve the full belt length and width, colour, texture, visible holes, edge stitching, buckle shape, finish and visible branding. Show the complete belt in the front view; never substitute a supporting trouser or clothing item.',
    bag:'Preserve the exact bag silhouette, proportions, colour, material appearance, straps, handles, closures, pockets, hardware and visible branding. Keep all supplied straps and attachments; never replace this bag with a styling accessory.'
  }[kind];
  const detail = kind === 'belt' ? 'the actual buckle, holes and visible stitching' : kind === 'bag' ? 'the actual visible closure, handles and hardware' : 'the actual visible label and cap';
  const view = type === 'detail' ? 'a close-up of '+detail : type === 'alternate' ? 'the complete product at a restrained three-quarter angle, showing a visibly different angle from the straight front without inventing its unseen back' : type === 'back' ? 'the back shown in the supplied real back reference' : 'the complete product from the front';
  return `Create one photorealistic product-only catalogue photograph of ${view} on a warm ivory studio background with natural shadows and even margins. The ORIGINAL PRODUCT PHOTO is the sole authority. ${identity} Remove people, body parts, unrelated products and the source background. No model, outfit, collage or added watermark. Preserve existing product labels; do not add text. Do not invent unseen details or a back view without a real back reference.`;
}

function seoSchema() {
  return {type:'object',additionalProperties:false,required:[...SEO_FIELDS,'tags'],properties:{
    ...Object.fromEntries(SEO_FIELDS.map(k=>[k,{type:'string'}])),
    tags:{type:'array',items:{type:'string'}}
  }};
}

function responseText(body) {
  if (body.output_text) return body.output_text;
  return (body.output || []).flatMap(item=>item.content || []).filter(c=>c.type==='output_text').map(c=>c.text || '').join('');
}

async function readApiResponse(response) {
  const body = await response.json().catch(()=>({}));
  if (!response.ok) {
    const detail = String(body.error && body.error.message || `HTTP ${response.status}`);
    const error = new Error(`OpenAI API: ${detail.slice(0,180)}`);
    const provider = body.error || {};
    error.api = {status:response.status};
    for (const field of ['code','type']) if(typeof provider[field]==='string')error.api[field]=provider[field].slice(0,100);
    const requestId=response.headers?.get?.('x-request-id') || detail.match(/\breq_[a-zA-Z0-9]+\b/)?.[0];
    if(requestId)error.api.requestId=String(requestId).slice(0,150);
    if(provider.moderation_details && typeof provider.moderation_details==='object') {
      const details=provider.moderation_details;
      error.api.moderationDetails={};
      if(['input','output','unknown'].includes(details.moderation_stage))error.api.moderationDetails.stage=details.moderation_stage;
      if(Array.isArray(details.categories))error.api.moderationDetails.categories=details.categories.filter(x=>typeof x==='string').slice(0,12).map(x=>x.slice(0,80));
    }
    throw error;
  }
  return body;
}

function isSafetyBlock(error) {
  return ['moderation_blocked','safety_violation'].includes(error?.api?.code) || /request was rejected by the safety system|moderation[_ -]blocked|safety[_ -]violation/i.test(String(error?.message||''));
}

function repairGuidance(fields,group,styling,type) {
  if (productProfile(group).productOnly) return accessoryPrompt(group, type);
  const style=normalizeStyling(styling,group);
  const category=garmentCategory(group);
  const modelView=['female','male','model-front','model-side','model-side-female','model-side-male'].includes(type);
  const guidance={
    garmentMatch:category==='lower'?'Keep ONLY the featured lower garment from the original: same waistband, rise, hip and leg silhouette, length, hem, seams and colour. Never replace it with the supporting top or add a matching top.':category==='upper'?'Keep the featured garment identical to the original photo in colour, neckline, seams, sleeves and silhouette.':'Keep the featured item identical to the original in shape, construction, proportions, colour and visible details.',
    productOnly:'Isolate only the featured product from the original. Remove other clothing and all visible people, body parts, mannequins and accessories.',
    singleFrame:modelView?'Output one model in one continuous photograph; no panels or split composition.':'Output only the featured product in one continuous photograph. No model, panels or split composition.',
    angleMatch:type.startsWith('model-side')?'Rotate the same model about 45 degrees and show head to shoes.':'Face the camera directly and show head to shoes.',
    fitMatch:category==='lower'?`Match the featured lower garment's waistband, rise, hip and leg silhouette, length and hem shown in the source. Do not judge it by shoulder seams.`:`Match the real garment shoulder and cut shown in the source, respecting the selected ${style.fit} fit only where the source supports it.`,
    pairMatch:category==='lower'?`Keep the featured lower garment unchanged and make only the supporting top visibly ${style.pair.toLowerCase()}.`:`Make the supporting bottom visibly ${style.pair.toLowerCase()}; distinguish baggy from straight by leg silhouette, not colour.`,
    shoeMatch:`Use the selected ${style.shoes.toLowerCase()} shape.`,
    tuckMatch:`Wear the top ${style.tuck.toLowerCase()}, with waist and hem visible.`,
    bagMatch:style.bagStyle==='None'?'No bag at all.':`Show only the selected ${style.bagColour} ${style.bagStyle.toLowerCase()}.`,
    shadesMatch:style.sunglasses?'Show selected understated sunglasses.':'No sunglasses.',
    capMatch:style.capStyle==='None'?'No cap.':`Show the selected ${style.capStyle.toLowerCase()}.`,
    chainMatch:style.chain==='None'?'No chain.':`Show the selected ${style.chain.toLowerCase()}.`,
    watchMatch:style.watch?'Show a subtle watch.':'No watch.',
    modelMatch:'Use exactly one model of the selected gender, with the garment unobstructed.',
    outfitContinuity:'Match the accepted front image: same person, trousers and trouser colour, shoes and accessories.'
  };
  return [...new Set(fields||[])].map(field=>guidance[field]).filter(Boolean).join(' ');
}

function requestSignal(timeout,signal) {
  const timed=AbortSignal.timeout(timeout);
  if(!signal)return timed;
  if(typeof AbortSignal.any==='function')return AbortSignal.any([signal,timed]);
  const controller=new AbortController();
  const abort=event=>controller.abort(event.target.reason);
  if(signal.aborted)controller.abort(signal.reason);
  else {signal.addEventListener('abort',abort,{once:true});timed.addEventListener('abort',abort,{once:true});
    controller.signal.addEventListener('abort',()=>{signal.removeEventListener('abort',abort);timed.removeEventListener('abort',abort);},{once:true});}
  return controller.signal;
}

async function generateImage({key, group, source, continuitySource=null, type, styling, repairFields=[], signal, model='gpt-image-1.5', fetchImpl=global.fetch}) {
  if (!IMAGE_TYPES.includes(type)) throw new Error('Unsupported pilot image view.');
  source = await require('./procurement-image-source').normalizeSource(source);
  if (continuitySource) continuitySource = await require('./procurement-image-source').normalizeSource(continuitySource);
  const form = new FormData();
  form.append('model', model);
  const sourceExt = source.mime==='image/png'?'.png':source.mime==='image/webp'?'.webp':'.jpg';
  if(continuitySource){
    const continuityExt=continuitySource.mime==='image/png'?'.png':continuitySource.mime==='image/webp'?'.webp':'.jpg';
    form.append('image[]',new Blob([continuitySource.buf],{type:continuitySource.mime}),'matching-front'+continuityExt);
    form.append('image[]',new Blob([source.buf],{type:source.mime}),'original-garment'+sourceExt);
  } else form.append('image', new Blob([source.buf],{type:source.mime}), 'source'+sourceExt);
  form.append('prompt', imagePrompt(group,type,styling,!!continuitySource)+(repairFields.length?' Correct these specific issues from the prior draft: '+repairGuidance(repairFields,group,styling,type):''));
  form.append('quality','medium');
  form.append('size','1024x1536');
  const response = await fetchImpl('https://api.openai.com/v1/images/edits', {
    method:'POST', headers:{Authorization:`Bearer ${key}`}, body:form, signal:requestSignal(180000,signal)
  });
  const body = await readApiResponse(response);
  const encoded = body.data && body.data[0] && body.data[0].b64_json;
  if (!encoded) throw new Error('OpenAI returned no image.');
  return {buffer:Buffer.from(encoded,'base64'),usage:body.usage || null,model};
}

async function preflightFit({key,group,source,styling,signal,model='gpt-4.1-mini',fetchImpl=global.fetch}) {
  const style=normalizeStyling(styling,group);
  const category=garmentCategory(group);
  if(category==='other'||style.fit==='Auto')return {status:'not-required',reason:''};
  source = await require('./procurement-image-source').normalizeSource(source);
  const schema={type:'object',additionalProperties:false,required:['status','reason'],properties:{status:{type:'string',enum:['compatible','conflict','uncertain']},reason:{type:'string'}}};
  const prompt=category==='lower'
    ? `Look ONLY at the original featured LOWER garment photograph. The user selected the length ${style.fit} for the model image. Is that length visibly compatible with the actual garment? Judge the waistband-to-hem extent and visible leg length; do not use shoulder seams, the supporting top, or the purchase title. The photograph is the authority. Return conflict ONLY for a clear visual contradiction, such as full-length trousers selected as Shorts / half, or shorts selected as Full length. A crop, fold, obstruction or camera angle alone is not proof. If the hem or length cannot be observed, return uncertain.`
    : `Look ONLY at the original garment photograph. The user selected ${style.fit} for the model image. Is that choice visibly compatible with the actual shoulder seam and cut of the garment in the photo? Ignore the purchase category and title; they may call a long-sleeve knit a T-shirt. A hanger, fold or camera angle alone does not prove a garment is oversized. Treat a vendor label such as 'muscle fit' as unreliable; the photo is the authority. 'Fitted' and 'Slim fit' describe a close natural-shoulder silhouette, not a rigid measurement. Return conflict ONLY for a clear, obvious visual contradiction (for example, unmistakably dropped shoulder and broad boxy cut versus fitted). If not observable, return uncertain. Do not compare any generated image or supporting trousers.`;
  const response=await fetchImpl('https://api.openai.com/v1/responses',{method:'POST',headers:{Authorization:`Bearer ${key}`,'Content-Type':'application/json'},
    body:JSON.stringify({model,store:false,max_output_tokens:180,input:[{role:'user',content:[{type:'input_text',text:prompt},{type:'input_image',image_url:`data:${source.mime};base64,${source.buf.toString('base64')}`,detail:'high'}]}],text:{format:{type:'json_schema',name:'sanki_fit_preflight',strict:true,schema}}}),signal:requestSignal(90000,signal)});
  const body=await readApiResponse(response),result=JSON.parse(responseText(body));
  if(!['compatible','conflict','uncertain'].includes(result.status))throw new Error('Invalid fit preflight response.');
  return {status:result.status,reason:String(result.reason||'').slice(0,220),model,usage:body.usage||null};
}

function stylingForPhoto(styling,fitPreflight) {
  // A wrong selected fit must not stop the entire three-view job or reshape the
  // real article. Keep the saved user controls untouched; only this generation
  // attempt follows the photographed cut instead of the conflicting fit.
  return fitPreflight?.status==='conflict'?{...styling,fit:'Auto'}:styling;
}

// A separate vision check, not the generator's own claim of success. The
// response is deliberately small and structured so a failed/uncertain check
// blocks approval without another image-generation charge or silent retry.
function imageCheckSchema() {
  const fields=['garmentMatch','productOnly','singleFrame','angleMatch','fitMatch','pairMatch','shoeMatch','tuckMatch','bagMatch','shadesMatch','capMatch','chainMatch','watchMatch','modelMatch','outfitContinuity'];
  const finding={type:'object',additionalProperties:false,required:['status','evidence'],properties:{status:{type:'string',enum:['pass','fail','uncertain']},evidence:{type:'string'}}};
  return {type:'object',additionalProperties:false,required:['detectedModelGender',...fields],properties:{detectedModelGender:{type:'string',enum:['woman','man','unclear','not-applicable']},...Object.fromEntries(fields.map(field=>[field,finding]))}};
}

function evaluateImageCheck(check,type,styling={},group={}) {
  const modelView=['female','male','model-front','model-side','model-side-female','model-side-male'].includes(type);
  const side=type==='model-side'||type.startsWith('model-side-');
  const style=normalizeStyling(styling,group);
  const expectedGender=type==='female'||type==='model-side-female'?'woman':type==='male'||type==='model-side-male'?'man':String(group.audience||'').toLowerCase()==='women'?'woman':String(group.audience||'').toLowerCase()==='men'?'man':null;
  if(modelView&&expectedGender&&check?.detectedModelGender!==expectedGender){
    const detected=check?.detectedModelGender;
    check={...(check||{}),modelMatch:{status:detected==='woman'||detected==='man'?'fail':'uncertain',evidence:detected==='woman'||detected==='man'?`Detected ${detected}; this product requires an adult ${expectedGender}.`:`Could not clearly verify that the model is an adult ${expectedGender}.`}};
  }
  const required=['garmentMatch','singleFrame'];
  if(!modelView&&['front','back','alternate','detail'].includes(type))required.push('productOnly');
  if(modelView) required.push('angleMatch','fitMatch','pairMatch','modelMatch','bagMatch','shadesMatch','capMatch','chainMatch','watchMatch');
  if(modelView&&style.shoes!=='Auto')required.push('shoeMatch');
  if(modelView&&style.tuck!=='Auto'&&garmentCategory(group)==='upper')required.push('tuckMatch');
  if(side) required.push('outfitContinuity');
  // A requested, unobtrusive accessory can disappear behind hair, a collar or
  // the camera angle. Keep that finding visible for human approval, but do not
  // discard an otherwise faithful garment and outfit (or buy another attempt).
  // Unrequested visible accessories remain a blocking mismatch.
  const advisory=modelView?required.filter(field=>
    field==='modelMatch'&&check?.[field]?.status==='uncertain'||
    (field==='chainMatch'&&style.chain!=='None'||field==='watchMatch'&&style.watch||field==='shadesMatch'&&style.sunglasses||field==='capMatch'&&style.capStyle!=='None')&&['fail','uncertain'].includes(check?.[field]?.status)
  ):[];
  const blocking=required.filter(field=>!advisory.includes(field));
  const missing=blocking.filter(field=>!check?.[field]||!['pass','fail','uncertain'].includes(check[field].status));
  const failed=blocking.filter(field=>check?.[field]?.status==='fail');
  const uncertain=blocking.filter(field=>check?.[field]?.status==='uncertain').concat(missing);
  const issues=failed.concat(uncertain).map(field=>`${field}: ${String(check?.[field]?.evidence||'Cannot verify from this image').slice(0,180)}`);
  const warnings=advisory.map(field=>`${field}: ${String(check?.[field]?.evidence||'Accessory not clearly visible').slice(0,180)}`);
  return {status:failed.length||uncertain.length?'needs-review':'pass',failed,uncertain,issues,warnings,
    productOnlyVerified:!modelView&&check?.productOnly?.status==='pass',expectedModelGender:expectedGender,detectedModelGender:check?.detectedModelGender};
}
function shouldRetryImageCheck(check,attempt,maxAttempts) {
  return check?.status==='needs-review'&&Array.isArray(check.failed)&&check.failed.length>0&&!(check.uncertain||[]).length&&attempt<maxAttempts;
}

function canAutoAcceptAdvisoryCheck(check) {
  const failed=Array.isArray(check?.failed)?check.failed:[];
  const uncertain=Array.isArray(check?.uncertain)?check.uncertain:[];
  const issues=Array.isArray(check?.issues)?check.issues.map(issue=>String(issue)):[];
  const legacyModelUncertainty=issues.length>0&&issues.every(issue=>/^modelMatch:\s*(?:Could not clearly verify|Cannot verify)/i.test(issue));
  return failed.length===0&&(uncertain.length>0&&uncertain.every(field=>field==='modelMatch')||uncertain.length===0&&legacyModelUncertainty);
}

function canAutoAcceptConfirmedColourCheck(check,confirmedColour) {
  const failed=Array.isArray(check?.failed)?check.failed:[];
  const uncertain=Array.isArray(check?.uncertain)?check.uncertain:[];
  const issues=Array.isArray(check?.issues)?check.issues.map(issue=>String(issue)):[];
  const colour=String(confirmedColour||'').trim().toLowerCase();
  if(!colour||failed.length!==1||failed[0]!=='garmentMatch'||uncertain.length||issues.length!==1||!/^garmentMatch:/i.test(issues[0]))return false;
  const issue=issues[0].toLowerCase(),escaped=colour.replace(/[.*+?^${}()|[\]\\]/g,'\\$&');
  return /colou?r mismatch|different colou?r/.test(issue)&&new RegExp(`(?:candidate|model)[^.;]{0,100}\\b${escaped}\\b|(?:appear|look|are|is)\\s+(?:\\w+\\s+){0,3}\\b${escaped}\\b[^.;]{0,20}(?:in|on)\\s+(?:the\\s+)?(?:candidate|model)`).test(issue);
}

async function verifyImage({key,group,source,generated,continuitySource=null,type,styling,signal,model='gpt-4.1-mini',fetchImpl=global.fetch}) {
  source = await require('./procurement-image-source').normalizeSource(source);
  if (continuitySource) continuitySource = await require('./procurement-image-source').normalizeSource(continuitySource);
  const candidate = await require('./procurement-image-source').normalizeSource({ buf: generated });
  const style=normalizeStyling(styling,group),side=type==='model-side'||type.startsWith('model-side-');
  const category=garmentCategory(group);
  const isModel=['female','male','model-front','model-side','model-side-female','model-side-male'].includes(type);
  const checks={type,featuredGarmentCategory:category,productColour:group.colour,genderOutputInstruction:'Return detectedModelGender as woman, man, unclear, or not-applicable (product-only images only).',
    chosenFit:style.fit,pair:style.pair,shoes:style.shoes,tuck:style.tuck,chain:style.chain,bag:style.bagStyle,bagColour:style.bagColour,
    sunglasses:style.sunglasses,cap:style.capStyle,watch:style.watch,modelOrigin:style.modelOrigin,modelGender:type==='female'||type==='model-side-female'?'female':type==='male'||type==='model-side-male'?'male':group.audience,
    femaleComplexion:style.femaleComplexion,maleComplexion:style.maleComplexion};
  const fitRule=category==='lower'
    ? 'For fitMatch, compare the FEATURED LOWER garment waistband, rise, hip and leg silhouette, length and hem against the original and matching front. Never use shoulder seams to judge a lower garment.'
    : 'For fitMatch, compare actual shoulder seams and garment width against the original and matching front; a tuck, changed pose, drape, lighting or camera angle alone does not prove a different fit.';
  const pairRule=category==='lower'
    ? `For pairMatch judge only the SUPPORTING TOP (${style.pair}); the trousers/lower garment are the featured product and must never be judged as the pair. If the supporting top is unclear, return uncertain.`
    : 'For pairMatch judge the supporting TROUSER CUT by leg silhouette: straight, baggy or tailored. Off-white, beige or another neutral trouser COLOUR is not evidence that straight trousers are wrong. If the trouser silhouette is hidden, return uncertain, never fail.';
  let prompt=`Independently inspect three images in this order: original product photo, generated candidate, then optional matching model-front photo. Compare visible evidence to ${JSON.stringify(checks)}. For EACH named finding return status pass, fail, or uncertain plus one short evidence sentence. Do not list generic complaints or mix criteria. Product garment must retain visible colour, construction and silhouette; if the purchase title or fit conflicts with the original photograph, the photograph wins. The confirmed productColour is authoritative when the original is dark, washed out or colour-ambiguous: if the candidate and matching front agree with productColour, lighting-related shade variation in the original is not a garmentMatch failure. Fail colour only for a clearly different hue from the confirmed productColour. For a women's top, an internal 'muscle fit' label and selected fitted/slim silhouette are not by themselves a contradiction; compare the actual shoulder seam and cut. ${fitRule} Fail only for a clearly changed garment cut; if the source does not establish the cut, return uncertain. singleFrame means one continuous photo/one person, not a diptych. Front angle is front-facing; three-quarter means body visibly rotated about 45 degrees rather than only a different crop. ${pairRule} For shoeMatch judge visible SHOE SHAPE: loafers are loafers whether black or brown. Do not infer leather material from pixels; black loafers do NOT fail 'leather loafers'. For tuckMatch use only a clearly visible waist or hem; if hidden, uncertain, not fail. Check bag style/colour only when a bag is requested; if None, any bag fails. Check shades, cap, chain and watch against selected presence/absence; do not mention a missing cap if None was selected. modelMatch checks visible model count and apparent requested gender: if the candidate clearly depicts a man when a woman was requested, or a woman when a man was requested, return fail regardless of whether the outfit matches. If the face and body are clearly visible and consistent with the requested adult gender, pass; ordinary variation in height, build or styling is not uncertainty. If appearance is genuinely ambiguous or obscured, return uncertain, not pass. Do not infer nationality from a face or penalize a complexion difference that lighting could explain. When a matching front is supplied, outfitContinuity requires the same visible model, featured garment, supporting outfit, shoes and accessories. For product-only views set all model-only findings to pass. If evidence is ambiguous, choose uncertain over fail. Report a failure only when the actual visual evidence contradicts the specific choice; do not judge one field by another field's colour or material.`;
  if (productProfile(group).productOnly) prompt = `Compare IMAGE 2, the generated candidate, against IMAGE 1, the original ${productProfile(group).kind} reference. For garmentMatch verify the actual featured product identity, proportions, colour, branding and every visible label, cap, buckle, strap, closure or hardware detail. Existing product packaging is permitted when present in the original; it is not supporting clothing. Printed text must match the reference; uncertain or unreadable label evidence must be uncertain, never guessed. For detail views compare only the visible close-up area; a faithful close-up does not need to show the full product. For back views use only the supplied real back photograph. For productOnly require no people, body parts or unrelated products. singleFrame requires one continuous photo, without panels or a collage. Return detectedModelGender not-applicable and set all model-only findings to pass. For EACH named finding return pass, fail or uncertain and a brief evidence sentence. ${accessoryPrompt(group,type)}`;
  const productOnlyRule=isModel?'For productOnly return pass; supporting clothing is allowed in model photographs.':'For productOnly, require ONLY the featured product, with no person, visible mannequin, body parts, supporting clothing or invented matching garments. A lower garment plus an invented matching top must fail, even if the trousers look correct. For garmentMatch, compare the featured product, never the supporting clothing from the source.';
  const content=[{type:'input_text',text:prompt+' '+productOnlyRule+' The original may show a person; judge productOnly solely from IMAGE 2, the generated candidate. Never report the person in IMAGE 1 as a person in IMAGE 2.'},
    {type:'input_text',text:'IMAGE 1 — ORIGINAL REFERENCE. Use this only to identify the featured garment.'},
    {type:'input_image',image_url:`data:${source.mime};base64,${source.buf.toString('base64')}`,detail:'high'},
    {type:'input_text',text:'IMAGE 2 — GENERATED CANDIDATE. This is the image being evaluated for productOnly and all other findings.'},
    {type:'input_image',image_url:`data:${candidate.mime};base64,${candidate.buf.toString('base64')}`,detail:'high'}];
  if(continuitySource)content.push({type:'input_text',text:'IMAGE 3 — MATCHING MODEL FRONT. Use only for outfit continuity.'},{type:'input_image',image_url:`data:${continuitySource.mime};base64,${continuitySource.buf.toString('base64')}`,detail:'high'});
  const response=await fetchImpl('https://api.openai.com/v1/responses',{method:'POST',headers:{Authorization:`Bearer ${key}`,'Content-Type':'application/json'},
    body:JSON.stringify({model,store:false,max_output_tokens:2200,input:[{role:'user',content}],text:{format:{type:'json_schema',name:'sanki_image_check',strict:true,schema:imageCheckSchema()}}}),
    signal:requestSignal(90000,signal)});
  const body=await readApiResponse(response),check=JSON.parse(responseText(body));
  return {...evaluateImageCheck(check,type,style,group),model,usage:body.usage||null};
}

async function generateSeo({key, group, source, signal, model='gpt-4.1-mini', fetchImpl=global.fetch}) {
  source = await require('./procurement-image-source').normalizeSource(source);
  const retail=retailFacts(group);
  const facts = {brand:'SANKI',productType:retail.productType,colour:group.colour,
    audience:group.audience,fit:retail.fit,sizes:group.sizeLabels};
  const namingRule=productProfile(group).productOnly ? 'Describe only the photographed accessory: its visible shape, colour, label, buckle, straps or hardware. Preserve readable brand wording, but never infer perfume scent, ingredients, volume, leather composition or unseen features. Do not describe an outfit or garment fit.' : String(group.audience||'').toLowerCase()==='women'&&!isWinter(group)
    ?'For women’s non-winter uppers, write "top", "knit top", "polo top", "crew-neck top" or another PHOTO-SUPPORTED style. Never say "muscle fit"; do not call an ordinary women’s top a generic T-shirt. "Polo T-shirt" is acceptable only when a polo collar is unmistakably visible.'
    :'For winter garments, preserve the bill’s confirmed product type (such as sweater, hoodie or jacket); do not relabel it as a top.';
  const prompt = `Inspect the actual product photo FIRST and use these confirmed facts: ${JSON.stringify(facts)}. Write distinctive, accurate storefront and SEO/AEO/GEO listing copy. The internal vendor design name and category are not customer-facing descriptions. ${productProfile(group).productOnly?'Describe only the visible product shape, colour, readable label, buckle, straps, closure or hardware; distinguish each colourway.':'Describe only visible neckline, collar, trim, pattern and silhouette; distinguish each colourway.'} ${namingRule} If fit is omitted, do not invent one. In displayName return only a concise visible STYLE descriptor, such as ${productProfile(group).productOnly?'"Clear Glass Bottle", "Rectangular Buckle" or "Structured Handle"':'"V-Neck Button-Detail Knit"'}; do not include SANKI, colour, fit, audience, size, product type, vendor code or SKU because the server adds those in a fixed catalogue order. ${productProfile(group).productOnly?'Do not use clothing terms or garment fit for accessories.':'Use "Button-Detail" consistently for a button placket, button trim or button details.'} Alt text must literally describe the photographed product, not make a generic streetwear claim. Do not infer fabric composition, origin, availability, COD or unseen details. Never use vendor codes or SKU in customer copy. Do not repeat the product type. Meta title <= 60 characters and meta description <= 155 characters. Tags should be 5-8 factual terms. bodyHtml may use only simple <p> tags.`;
  const response = await fetchImpl('https://api.openai.com/v1/responses',{
    method:'POST',headers:{Authorization:`Bearer ${key}`,'Content-Type':'application/json'},
    body:JSON.stringify({model,store:false,max_output_tokens:900,input:[{role:'user',content:[
      {type:'input_text',text:prompt},
      {type:'input_image',image_url:`data:${source.mime};base64,${source.buf.toString('base64')}`}
    ]}],text:{format:{type:'json_schema',name:'sanki_listing_copy',strict:true,schema:seoSchema()}}}),
    signal:requestSignal(90000,signal)
  });
  const body = await readApiResponse(response);
  const seo = JSON.parse(responseText(body));
  if (SEO_FIELDS.some(k=>typeof seo[k]!=='string' || !seo[k].trim()) || !Array.isArray(seo.tags) || !seo.tags.length) throw new Error('OpenAI returned incomplete SEO copy.');
  if(seoCopyNeedsReview(seo,group))throw new Error('AI copy used an unsuitable women’s category/fit or a generic display name; no SEO draft was saved. Retry after reviewing product facts.');
  return {seo,usage:body.usage || null,model};
}

async function extractInvoice({key, buffer, mime='image/jpeg', model='gpt-4.1-mini', fetchImpl=global.fetch}) {
  const source = await require('./procurement-image-source').normalizeSource({ buf: buffer, mime });
  buffer = source.buf; mime = source.mime;
  const productTypes=['','Shirt','T-Shirt','T-Shirt Hood','Jeans','Trouser','Lower','Shorts','Jogger','Coord Set','Jorts','Sando','Bag','Denim Joggers','Top','Perfumes','Belts'];
  const colours=['','Black','Blue','Brown','Cream','Green','Grey','Maroon','Orange','Pink','Purple','Red','White','Yellow','Beige','Sky Blue','Olive','Khaki','Golden','Silver'];
  const sizes=['','FS','S','M','L','XL','XXL','3XL','4XL','24','26','28','30','32','34','36','38','40','42','44'];
  const line={type:'object',additionalProperties:false,required:['designName','designCode','sourceDescription','productType','colour','sourceColour','fit','sizeLabel','chinaSize','qty','perPcsYuan','confidence','reviewReason'],properties:{
    designName:{type:'string'},designCode:{type:'string'},sourceDescription:{type:'string'},productType:{type:'string',enum:productTypes},colour:{type:'string',enum:colours},sourceColour:{type:'string'},fit:{type:'string'},sizeLabel:{type:'string',enum:sizes},chinaSize:{type:'string'},qty:{type:'number'},perPcsYuan:{type:'number'},confidence:{type:'string',enum:['high','medium','low']},reviewReason:{type:'string'}
  }};
  const schema={type:'object',additionalProperties:false,required:['vendor','billNo','datePurchase','invoiceQty','invoiceAmount','lines','warnings'],properties:{vendor:{type:'string'},billNo:{type:'string'},datePurchase:{type:'string'},invoiceQty:{type:'number'},invoiceAmount:{type:'number'},lines:{type:'array',items:line},warnings:{type:'array',items:{type:'string'}}}};
  const prompt=`Read this Chinese vendor invoice exactly as an inventory intake document. Translate product types and colours to the allowed English values. For EVERY row, copy the printed Chinese colour text into sourceColour even when you successfully map colour to English; retain the printed Chinese product description in sourceDescription. For size labels, 2XL or 2X always means XXL, and 3XL or 3X means 3XL; never interpret 2XL as waist 24. Expand size grids: create one line for every design + colour + size cell whose quantity is greater than zero. If a design code is printed once above several colour rows, repeat it on every resulting line. If a product has no size breakdown, create one line for each colour and leave sizeLabel blank. Unit price is RMB per piece, never the subtotal. Read invoiceQty and invoiceAmount only from explicit printed totals; use 0 when the screenshot is partial and no total is visible. Do not invent obscured values. Mark uncertain or missing fields with confidence low and explain them in reviewReason. Date must be YYYY-MM-DD. Vendor/customer names and bill numbers may be Chinese or Latin. Return every visible product row.`;
  const response=await fetchImpl('https://api.openai.com/v1/responses',{method:'POST',headers:{Authorization:`Bearer ${key}`,'Content-Type':'application/json'},body:JSON.stringify({model,store:false,max_output_tokens:12000,input:[{role:'user',content:[{type:'input_text',text:prompt},{type:'input_image',image_url:`data:${mime};base64,${buffer.toString('base64')}`,detail:'high'}]}],text:{format:{type:'json_schema',name:'sanki_invoice',strict:true,schema}}}),signal:AbortSignal.timeout(120000)});
  const body=await readApiResponse(response);
  return {...JSON.parse(responseText(body)),model,usage:body.usage||null};
}

module.exports={productProfile,IMAGE_TYPES,MODEL_VIEWS,stylingChanges,pilotTypes,garmentCategory,normalizeStyling,stylingPrompt,imagePrompt,generateImage,isSafetyBlock,repairGuidance,preflightFit,stylingForPhoto,verifyImage,evaluateImageCheck,shouldRetryImageCheck,canAutoAcceptAdvisoryCheck,canAutoAcceptConfirmedColourCheck,generateSeo,extractInvoice,responseText,castDescription,retailFacts,seoCopyNeedsReview,isWinter};
