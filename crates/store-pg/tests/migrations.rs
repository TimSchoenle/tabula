//! Applied migrations never change.
//!
//! sqlx records each migration's SHA-384 in `tabula._sqlx_migrations` and refuses to start when a
//! file it already applied no longer matches, so editing a released migration breaks every
//! existing deployment. Needs no database: it reads the migrations embedded at compile time.

/// Version and SHA-384 of every migration. Append a line for a new migration; never edit one.
const APPLIED: &[(i64, &str)] = &[
    (
        1,
        "5f911e9173ba35ea63c4b7f887ffa028bedda2e670c76506a8126d5434094972b707dbc07de265e34a98b11fbd4a0463",
    ),
    (
        2,
        "57e725487c958f078be913399d95e218c1543359ec02b0605d3e671daafdd0c5468edda924aabbd29394303fa12bd52f",
    ),
    (
        3,
        "50ab67f6adb4a3c8304ede505f08fc46bfcf052735b55f1514d47d5449c0102bac1933fc05e0e06b82bfebf6febfde7a",
    ),
    (
        4,
        "2708b31b0a7591668d4b2a45d3fd03879a698d7a31d2dba2cfd74cb7579c3f02465302899869fc716aec89d009b5ca54",
    ),
    (
        5,
        "aa73a5195b02c97fba70fb826fe723bac853339f02693cb6df12f86062b10ae3186cceae399fbfca1bb01a2cfe4ef6b6",
    ),
    (
        6,
        "b65e7d36e18a32258cfb971cefbd6feea993b96fc45a3753fbce27bd4ef1318cffafde4d5508d2c70e7b673bd927e63c",
    ),
    (
        7,
        "f1a7d16d6dcd01e0e6c1a0ca803394f033ea90345dfbae7cd010b1467f51f88dee2d545c54ef014d2548eddbdd5f75b1",
    ),
    (
        8,
        "bb03bd98f02e1bcc8e113cb1b87f9702f96fccca089f255328fa918db580faecdb08c388404cc2f45ef4c49849825315",
    ),
    (
        9,
        "63161417ae9282f5d24314aeec5fac4da6d12fa3c865eff4c192256a77381a13adee322618473a299d156e4046516cbe",
    ),
    (
        10,
        "c28c83f4f97403fb2c48aa71bd612adde01e542cdda45f9aca41e21fb648a475631270ee7978afc46d3bf4629a15e5e3",
    ),
    (
        11,
        "8f335d9777b9bd4547ecfb3b7d272011430c77ae2eb88763bb4b00cb68cdb4598d358702e1f47a4cadde1a5bea7a3c7f",
    ),
    (
        12,
        "48d55aab67275a07db22afa7eff22db5a55796237d231b4de130379c50100b690120eb9792ae3b1687c0825fe8f9e978",
    ),
    (
        13,
        "3d9b0c6e53a0a0e763c26f62394a908703ce199b9fc409b20bda99f6ad15f817b765d7f0d5af78ef0328eaa04240d8dc",
    ),
    (
        14,
        "aee3dbfbc49613be9424c342dd16cf85f6bd307872401217428851a05b984eed01cdbedc1bee8759a148702b311e61f1",
    ),
    (
        15,
        "b2e1c2c0cae690eb9acf8493e4aa65b5f9f252dd1d7cb7fa78ea3542c7db5005390591d3a1c8df409e3e22f26e3680e9",
    ),
    (
        16,
        "7116fc3d58712b944b125876f37c3c6074a58d3c50394fc33a471acc1917f892c744f7defc93fca818aaffaabca131ef",
    ),
    (
        17,
        "b83b25b731784d41820917158fa8fed6db728282529fe3f86b5e06ed47e0516feadebe1037d8617e13c2b1854ce8eb41",
    ),
    (
        18,
        "8a8d4a82e0c11dd789a924cd943d6ea0188f196e87f27c2089df3c47a8363a98b43d8a714243079bd65110e90ac5f536",
    ),
    (
        19,
        "c26dbd932177255ad332235cc78e657ba5d6fe8ca269af555f8c5ab9f9d8b678ed13d09a23cbc8539b1cae22ff05a1e9",
    ),
    (
        20,
        "545e2252fc6166601a5d462fa20d7277cb8013a84afd8a4aa9582c91f4dd1ee2f16d93a612867ab18554e5c419ca9e7c",
    ),
    (
        21,
        "c9df50588a2a3f96f404c87ce49fc3bd30b23503d80324a5f886a46394ed6da5e4dc31c759d689a124ec694e8a181dba",
    ),
    (
        22,
        "25795a1d0b30e21534f95018b52c6fe4b3465271ba7d42256a98c0d7b1f83740fe2e115c6de823ec27aa5563ffed7f36",
    ),
    (
        23,
        "ca5caf5efd103af30a498e819366b0a78d53751eb7881386d8f0c1cb593bfc37c68a558ffa1857845ea1a7339d32f8b6",
    ),
    (
        24,
        "7ce044eaf41bfcfc67f543ecd972e51bc7844d4c78a062a0d0a34ce16ef2cd923580936eb3c739369d370857613b229e",
    ),
    (
        25,
        "1c343b078b359c0f5a34c2f527b06a1ba879fb8b22da7b74a86f72d757a42eebfade1b8efe3d36b454f9dd198f2879e9",
    ),
    (
        26,
        "845b94f92064e2e1b2d4f97ed8c01ac71217a28c42d914d3d108a9e0c6a4eea1cbe166f7b546b47a39d20f96d071a4e4",
    ),
    (
        27,
        "6c5ffbe38651be5371153d75b52cfdf2cc8239dc61c55c08ab74af8aef8861b94a8a7becdc4ed500450f3e7958b6adf9",
    ),
    (
        28,
        "0f711cb01ac77be3749d245748f2e0a54ed1921df7268c7d21bda61200937b5d06e54a1d7bdc9c879a1245be101f0bcb",
    ),
    (
        29,
        "48be157dd5565afe87621e5e11128d65f83278d175bd85b1ef035c1b7de3b2e00ffd6497f0dcc9e19091d59f9b9b8fa2",
    ),
    (
        30,
        "1b693af74252155c94b9bcff374858b1841b0df25e7aa881d01633f948844998c2447d89aec9fd5bf4d2413a3e655920",
    ),
    (
        31,
        "afe204775210ffa9d09e8e624479f24fe2f63049563b5b9e38806bd287df30a14cc7b829e7271bac83bb882d0837ebbe",
    ),
    (
        32,
        "221e4af4f7e816bd288fe90d484c16698941ad04326a0c2757632a99af520b068acb65c18713a5c493f46286a48503ba",
    ),
    (
        33,
        "c2e101e25cb7ed939ace734eb8beccd756b437bde22da20e6b26d75c34c6a8fbc08200ade6b776add30ec56a604b4a59",
    ),
    (
        34,
        "08f4b008a9f76d89369904688d276af351ab68760d35e109fd8ee00c7d51ce08c9f1afabf93ea8637b8109d2389aa9bc",
    ),
    (
        35,
        "b3c56333f10b53c1f6aafcb22a92a6fea655b55eb83f0fe3d2ce9cb197d36d8920e9569578ed7a8d54c645fa18123e64",
    ),
    (
        36,
        "b247d6cab85eefdecb62a49f0d7c4a440e504deefcbb638aad677c75e4ab972bd80b1b3e51fc9e80bfb177f660154b35",
    ),
];

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut out, byte| {
            write!(out, "{byte:02x}").expect("writing to a String cannot fail");
            out
        })
}

#[test]
fn migrations_are_unchanged() {
    let migrator = sqlx::migrate!("./migrations");
    let embedded: Vec<(i64, String)> = migrator
        .iter()
        .map(|migration| (migration.version, hex(&migration.checksum)))
        .collect();
    let pinned: Vec<(i64, String)> = APPLIED
        .iter()
        .map(|&(version, checksum)| (version, checksum.to_owned()))
        .collect();
    assert_eq!(
        embedded, pinned,
        "a migration was edited, removed or added without pinning it in APPLIED"
    );
}
