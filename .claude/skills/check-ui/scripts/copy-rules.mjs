// Wording that could sit on any product's page. Shared by scan-source and check-page.
export const FILLER = [
  /\b(unlock|unleash|harness) (the |your )?(full |true )?(power|potential|creativity|future)\b/i,
  /\b(elevate|supercharge|revolutioni[sz]e|transform|streamline|empower) (your|the way|how)\b/i,
  /\b(seamless(ly)?|effortless(ly)?|cutting-edge|next-gen(eration)?|game-chang(er|ing)|world-class|best-in-class|state-of-the-art)\b/i,
  /\btake (your|it) .{0,30}to the next level\b/i,
  /\b(all-in-one|one-stop) (platform|solution|shop)\b/i,
  /\bbuilt for (the )?(modern|teams of all sizes)\b/i,
  /\b(everything|all) you need to\b/i,
  /\bin today['’]s fast-paced\b/i,
  // Indonesian
  /\b(tingkatkan|maksimalkan) (produktivitas|potensi|bisnis)\b/i,
  /\b(solusi (terbaik|lengkap|inovatif)|revolusioner|tanpa ribet)\b/i,
];

export const VAGUE_ACTION = /^(get started( (now|today|free|for free))?|learn more|discover more|explore( more)?|click here|submit|selengkapnya|pelajari lebih lanjut|mulai sekarang)$/i;

export const INVENTED_PROOF = [
  /\b(trusted|loved|used) by (over |more than )?[\d,.]+ ?[km]?\+? ?(\w+ )?(teams|companies|users|customers|creators|developers|businesses)\b/i,
  /\b(john|jane) (doe|smith)\b/i,
  /\bsarah (chen|johnson|k\.)/i,
  /\b(acme|globex|initech) ?(inc|corp|co)?\b/i,
  /\blorem ipsum\b/i,
];

// An em or en dash, or a hyphen used as one between words. Compound words like "sign-in" are fine.
export const DASH = /[—–]|\p{L} -{1,2} \p{L}/u;

export const EMOJI = /\p{Extended_Pictographic}(?<![©®™↔↕↩↪▶◀])/u;

export const matchAny = (rules, text) => {
  for (const rule of rules) {
    const found = text.match(rule);
    if (found) return found[0];
  }
  return null;
};
