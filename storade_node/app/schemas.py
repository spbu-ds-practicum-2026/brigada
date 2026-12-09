from pydantic import BaseModel,Field,ConfigDict
class PostIn(BaseModel):
    model_config=ConfigDict(str_strip_whitespace=True)
    postId:str=Field(min_length=1,max_length=100)
    authorId:str=Field(min_length=1,max_length=100)
    text:str=Field(min_length=1,max_length=500)
    createdAt:str=Field(min_length=1,max_length=40)
class CommentIn(BaseModel):
    model_config=ConfigDict(str_strip_whitespace=True)
    commentId:str=Field(min_length=1,max_length=100)
    postId:str=Field(min_length=1,max_length=100)
    authorId:str=Field(min_length=1,max_length=100)
    text:str=Field(min_length=1,max_length=300)
    createdAt:str=Field(min_length=1,max_length=40)
