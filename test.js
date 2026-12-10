const response = await fetch("http://localhost:8080",
    {
        method: 'POST',
        headers: {
            'Content-Type': 'application/json',
        },
        body: JSON.stringify({message: "Hello!"})
    }
)

console.log(response)

const response2 = await fetch("http://localhost:8080",
    {
        method: 'GET',
    }
)

console.log(response2)
const body = await response2.json()
console.log(body.message_id)

const newBody = JSON.stringify({message_id: body.message_id})
console.log(newBody)

const response3 = await fetch("http://localhost:8080/ack",
    {
        method: "POST",
        body: newBody
    }
)

console.log(response3)

const response4 = await fetch("http://localhost:8080",
    {
        method: 'GET',
    }
)

console.log(response4)
const body2 = await response4.text()
console.log(body2)