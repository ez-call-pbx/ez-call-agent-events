const database = require('../db/');
const Sequelize = require('sequelize');

const Pause = database.define(
  'pauses',
  {
    id: {
      type: Sequelize.INTEGER,
      autoIncrement: true,
      allowNull: false,
      primaryKey: true,
    },
    name: {
      type: Sequelize.STRING,
      allowNull: true,
    },
    description: {
      type: Sequelize.STRING,
      allowNull: true,
    },
    type: {
      type: Sequelize.STRING,
      allowNull: true,
    },
    limit: {
      type: Sequelize.INTEGER,
      allowNull: true,
      get() {
        const value = this.getDataValue('limit');
        return value > 0 ? value / 60 : value;
      },
    },
    tolerance: {
      type: Sequelize.INTEGER,
      allowNull: true,
      get() {
        const value = this.getDataValue('tolerance');
        return value > 0 ? value / 60 : value;
      },
    },
    active: {
      type: Sequelize.CHAR(1),
      allowNull: true,
      get() {
        return this.getDataValue('active') === '1';
      },
      set(value) {
        this.setDataValue('active', value ? '1' : '0');
      },
    },
    isLogin: {
      type: Sequelize.CHAR(1),
      allowNull: true,
      get() {
        return this.getDataValue('isLogin') === '1';
      },
      set(value) {
        this.setDataValue('isLogin', value ? '1' : '0');
      },
    },
    created_at: {
      type: Sequelize.DATE,
      allowNull: true,
    },
    updated_at: {
      type: Sequelize.DATE,
      allowNull: true,
    },
    deleted_at: {
      type: Sequelize.DATE,
      allowNull: true,
    },
  },
  {
    timestamps: false,
    freezeTableName: true,
    defaultScope: {
      attributes: { exclude: ['created_at', 'updated_at', 'deleted_at'] },
      where: {
        deleted_at: null,
      },
    },
  }
);

module.exports = Pause;
