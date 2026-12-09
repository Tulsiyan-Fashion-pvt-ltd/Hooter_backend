def gid_to_id(gid):
    gid_split = gid.split('/')
    id= gid_split[len(gid_split)-1]
    return id