use diesel::{sql_types::Text, Connection as _, PgConnection, QueryableByName, RunQueryDsl};
use sqlx::{Connection as _, PgConnection as SqlxConnection};
#[derive(QueryableByName)]
struct Label {
    #[diesel(sql_type = Text)]
    label: String,
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let url = std::env::var("LAB_DSN").expect("isolated test DSN");
    let result: Result<String, String> = match std::env::args().nth(1).as_deref() {
        Some("diesel") => PgConnection::establish(&url)
            .map_err(|e| e.to_string())
            .and_then(|mut db| {
                diesel::sql_query("SELECT label FROM inventory WHERE id=$1")
                    .bind::<diesel::sql_types::BigInt, _>(1_i64)
                    .get_result::<Label>(&mut db)
                    .map(|x| x.label)
                    .map_err(|e| e.to_string())
            }),
        Some("sqlx") => {
            async {
                let mut db = SqlxConnection::connect(&url)
                    .await
                    .map_err(|e| e.to_string())?;
                sqlx::query_scalar("SELECT label FROM inventory WHERE id=$1")
                    .bind(1_i64)
                    .fetch_one(&mut db)
                    .await
                    .map_err(|e| e.to_string())
            }
            .await
        }
        _ => panic!("select driver"),
    };
    match result {
        Ok(label) => println!("{}", label),
        Err(e) => {
            eprintln!("{}", e);
            std::process::exit(1)
        }
    }
}
