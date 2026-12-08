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
        "5a9af1e3bc325132ebfb0926e91546453c8f6f2b7f779c86fbde2c12874c515ea0da3802a2312cfbf50891374a45115c",
    ),
    (
        25,
        "bf1f8dd08b2003a9e8c1fca539fe37f609fb24ea289e760dc1692e42aebcc618ca2753ee1a65037135de24cf30d12b91",
    ),
    (
        26,
        "4d18b2446fa0c2df5305c844ac2546d36def975a922799c789e28478063f8533cfb1f5b85c88a72d5d06ace29fcbabaa",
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
