# api/constants package

# 拥有特殊权限的机器人账号（username 全局唯一）。
# 这些名字不能落到真人手里，否则会命中 api/permissions.py 里的免组校验分支。
BUG_AGENT_ROBOT_USERNAME = 'bugagent_robot'
RESERVED_ROBOT_USERNAMES = frozenset({
    BUG_AGENT_ROBOT_USERNAME,
    'testagent_robot',
    'srs_robot',
    'qastudio_robot',
})
