const response = await fetch("http://localhost:8080/pop/1",
    {
        method: 'GET',
        headers: {
            'Content-Type': 'application/json',
        },
        //body: JSON.stringify({message: "Hello!"})
    }
)

console.log(response)
console.log(await response.json())