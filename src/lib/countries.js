/** 国家代码与中文名映射，以及地区字符串的解析。 */

const COUNTRY_NAMES = {
  CN: '中国', US: '美国', JP: '日本', KR: '韩国', SG: '新加坡',
  HK: '香港', TW: '台湾', GB: '英国', DE: '德国', FR: '法国',
  RU: '俄罗斯', CA: '加拿大', AU: '澳大利亚', IN: '印度', BR: '巴西',
  NL: '荷兰', SE: '瑞典', CH: '瑞士', IT: '意大利', ES: '西班牙',
  PL: '波兰', TR: '土耳其', ID: '印尼', VN: '越南', TH: '泰国',
  MY: '马来西亚', PH: '菲律宾', UA: '乌克兰', MX: '墨西哥', AE: '阿联酋',
  ZA: '南非', SA: '沙特', AR: '阿根廷', BE: '比利时', AT: '奥地利',
  IL: '以色列', IE: '爱尔兰', PT: '葡萄牙', FI: '芬兰', NO: '挪威',
  DK: '丹麦', CZ: '捷克', HU: '匈牙利', RO: '罗马尼亚', BG: '保加利亚',
  SK: '斯洛伐克', LT: '立陶宛', LV: '拉脱维亚', EE: '爱沙尼亚', HR: '克罗地亚',
  SI: '斯洛文尼亚', GR: '希腊', IS: '冰岛', LU: '卢森堡', MT: '马耳他',
  CY: '塞浦路斯', LI: '列支敦士登', MC: '摩纳哥', AD: '安道尔', SM: '圣马力诺',
  AZ: '阿塞拜疆', KZ: '哈萨克斯坦', UZ: '乌兹别克', KG: '吉尔吉斯', TJ: '塔吉克',
  TM: '土库曼', MN: '蒙古', KP: '朝鲜', BD: '孟加拉', LK: '斯里兰卡',
  NP: '尼泊尔', BT: '不丹', MV: '马尔代夫', PK: '巴基斯坦', AF: '阿富汗',
  IR: '伊朗', IQ: '伊拉克', SY: '叙利亚', LB: '黎巴嫩', JO: '约旦',
  PS: '巴勒斯坦', KW: '科威特', QA: '卡塔尔', BH: '巴林', OM: '阿曼',
};

export function countryName(code) {
  return COUNTRY_NAMES[String(code ?? '').toUpperCase()] || '';
}

/** 从地区字符串（形如 `US美国`）中提取两位国家代码，无法识别时返回 null。 */
export function countryCodeOf(result) {
  const match = String(result ?? '').trim().match(/^([A-Za-z]{2})/);
  if (!match) return null;
  const code = match[1].toUpperCase();
  return code === 'UN' ? null : code;
}

/** 组装输出用地区字符串：`US美国`。 */
export function formatRegion(code, fallbackName) {
  const normalized = String(code ?? '').toUpperCase();
  return `${normalized}${countryName(normalized) || fallbackName || '未知'}`;
}
