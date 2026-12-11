window.applyBranding=function(settings){const s=settings||{};
const set=(key,value)=>{const text=String(value||'').trim();if(!text)return;document.querySelectorAll(`[data-brand="${key}"]`).forEach(el=>{el.textContent=text})};
set('nav',s.navBrand);set('footer',s.footerBrand||s.navBrand);set('footerTagline',s.footerTagline);set('footerText',s.footerText);
};
