#[export]
pub async fn name_length(person: Person) -> u32 {
    person.name.len() as u32
}
