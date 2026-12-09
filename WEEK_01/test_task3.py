from main import UserCreate

def test_UserCreate():
    user = UserCreate(username="Ahmed", age="30")

    assert user.username == "Ahmed"
    assert user.age == 30